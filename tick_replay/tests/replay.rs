use std::{fs::File, path::PathBuf, sync::atomic::{AtomicUsize, Ordering}, sync::Arc};
use arrow_array::{RecordBatch, UInt32Array, Int64Array, UInt64Array};
use parquet::arrow::ArrowWriter;
use tick_replay::{Ticks, Counts, publish};
use backtest_engine::event_engine::{CentralEventEngine, IndicatorProducer, SnapshotView, Strategy, event_block_channel};
use backtest_engine::indicator_plan::IndicatorPlan;
use backtest_engine::market::{MarketDefinition, MarketRegistry};
use backtest_engine::order::OrderActions;

struct Fixture(PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) { let _ = std::fs::remove_file(&self.0); }
}

fn file(bases: &[i64], groups: &[&[u32]]) -> Fixture {
    static ID: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!("bte3-{}-{}.parquet", std::process::id(), ID.fetch_add(1, Ordering::Relaxed)));
    let mut writer = None;
    let mut price = 1000;
    for offsets in groups {
        let prices: Vec<i64> = (0..offsets.len()).map(|_| { price += 1; price }).collect();
        let mut batch = RecordBatch::try_from_iter(vec![
            ("offset_us", Arc::new(UInt32Array::from(offsets.to_vec())) as arrow_array::ArrayRef),
            ("trade_price", Arc::new(Int64Array::from(prices))),
            ("trade_qty", Arc::new(UInt64Array::from(vec![50_000_000; offsets.len()]))),
        ]).unwrap();
        batch.schema_metadata_mut().insert("row_group_bases_us", serde_json::to_string(bases).unwrap());
        let w = writer.get_or_insert_with(||ArrowWriter::try_new(File::create_new(&path).unwrap(), batch.schema(), None).unwrap());
        w.write(&batch).unwrap();
        w.flush().unwrap();
    }
    writer.unwrap().close().unwrap();
    Fixture(path)
}

#[derive(Default)]
struct Seen(Vec<(i64, Vec<(u32, f64)>)>);
impl Strategy for Seen {
    fn on_snapshot(&mut self, view: &SnapshotView<'_>, _: &mut OrderActions<'_>) {
        self.0.push((view.timestamp_ns(), view.iter().map(|event| {
            assert_eq!(event.bar.volume, 0.5);
            (event.instrument.slot, event.bar.close)
        }).collect()));
    }
}

#[test]
fn sparse_merge_preserves_ties_across_groups_batches_and_fifo_wraps() {
    let a = file(&[0, 100, 103, 800, 999], &[&[1, 2], &[1, 3, 3], &[0, 5], &[1, 2], &[0]]);
    let b = file(&[90, 800], &[&[13, 16, 18], &[1, 3]]);
    let expected = vec![
        (103000, vec![(0, 10.04), (0, 10.05), (0, 10.06), (1, 10.01)]),
        (106000, vec![(1, 10.02)]),
        (108000, vec![(0, 10.07), (1, 10.03)]),
        (801000, vec![(0, 10.08), (1, 10.04)]),
        (802000, vec![(0, 10.09)]),
    ];
    let registry = MarketRegistry::new(vec![MarketDefinition::new("test", vec!["a".into(), "b".into()]).unwrap()]).unwrap();
    let plan = IndicatorPlan::new(vec![]).unwrap();
    for rows in [1, 2, 3, 64] {
        let ticks = Ticks::open(&[vec![a.0.clone()], vec![b.0.clone()]], 103..803, rows).unwrap();
        let mut producer = IndicatorProducer::new(&plan, &registry);
        let mut engine = CentralEventEngine::new(&registry, 0, Seen::default());
        let (mut tx, mut rx) = event_block_channel(2, 2, 4, 0).unwrap();
        std::thread::scope(|scope| {
            let worker = scope.spawn(move ||publish(ticks, 4, &mut producer, &mut tx));
            while let Some(result) = rx.receive_mut(|block| engine.process_block(block)) { result.unwrap() }
            assert_eq!(worker.join().unwrap().unwrap(), Counts { events: 10, timestamps: 5 });
        });
        assert_eq!(engine.strategy().0, expected);
    }
}

#[test]
fn strategies_can_look_back_at_ticks() {
    #[derive(Default)]
    struct Previous(Vec<(f64, Option<f64>)>);
    impl Strategy for Previous {
        fn look_back(&self) -> usize { 2 }
        fn on_snapshot(&mut self, view: &SnapshotView<'_>, _: &mut OrderActions<'_>) {
            let instrument = view.iter().next().unwrap().instrument;
            let price = |ago| view.past(instrument, ago).map(|past| past.bar.close);
            self.0.push((price(0).unwrap(), price(2)));
        }
    }
    let f = file(&[0, 50], &[&[1, 1, 4], &[0, 9]]);
    let registry = MarketRegistry::new(vec![MarketDefinition::new("test", vec!["a".into()]).unwrap()]).unwrap();
    let mut producer = IndicatorProducer::new(&IndicatorPlan::new(vec![]).unwrap(), &registry);
    let mut engine = CentralEventEngine::new(&registry, 0, Previous::default());
    let (mut tx, mut rx) = event_block_channel(8, 2, 2, 0).unwrap();
    publish(Ticks::open(&[vec![f.0.clone()]], 0..100, 64).unwrap(), 2, &mut producer, &mut tx).unwrap();
    drop(tx);
    while let Some(result) = rx.receive_mut(|block| engine.process_block(block)) { result.unwrap() }
    // Two ticks share the first timestamp, so the strategy first sees both.
    assert_eq!(engine.strategy().0, [(10.02, None), (10.03, Some(10.01)), (10.04, Some(10.02)), (10.05, Some(10.03))]);
}

#[test]
fn empty_ranges_and_unsigned_offsets() {
    let f = file(&[100], &[&[0, u32::MAX]]);
    assert!(Ticks::open(&[vec![f.0.clone()]], 100..100, 1).unwrap().next().is_none());
    assert!(Ticks::open(&[vec![f.0.clone()]], 101..102, 1).unwrap().next().is_none());
    let ticks = Ticks::open(&[vec![f.0.clone()]], 101..4_294_967_396, 1).unwrap().collect::<anyhow::Result<Vec<_>>>().unwrap();
    assert_eq!(ticks.len(), 1);
    assert_eq!(ticks[0].trade.timestamp_ns, 4_294_967_395_000);
}

#[test]
fn oversized_timestamp_fails_before_publishing_a_partial_group() {
    let f = file(&[0], &[&[5, 5, 5]]);
    let registry = MarketRegistry::new(vec![MarketDefinition::new("test", vec!["a".into()]).unwrap()]).unwrap();
    let mut producer = IndicatorProducer::new(&IndicatorPlan::new(vec![]).unwrap(), &registry);
    let (mut tx, mut rx) = event_block_channel(2, 2, 2, 0).unwrap();
    let ticks = Ticks::open(&[vec![f.0.clone()]], 0..6, 1).unwrap();
    assert!(publish(ticks, 2, &mut producer, &mut tx).is_err());
    drop(tx);
    assert!(rx.receive_mut(|block| block.len()).is_none());
}

#[test]
fn invalid_input_stops_replay() {
    let malformed = file(&[0], &[&[1], &[2]]);
    assert!(Ticks::open(&[vec![malformed.0.clone()]], 0..3, 1).is_err());
    let unsorted = file(&[100, 50], &[&[1], &[2]]);
    let mut ticks = Ticks::open(&[vec![unsorted.0.clone()]], 0..200, 1).unwrap();
    assert!(ticks.next().unwrap().is_err());
    assert!(ticks.next().is_none());
    let overflow = file(&[i64::MAX/1000], &[&[1]]);
    assert!(Ticks::open(&[vec![overflow.0.clone()]], 0..i64::MAX, 1).is_err());
}
