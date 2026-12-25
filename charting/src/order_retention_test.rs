use super::*;
use arrow_array::UInt32Array;
use parquet::arrow::ArrowWriter;
use std::fs::File;

#[test]
fn compact_and_full_ema_replays_match() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "bte4-{}-{}.parquet",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    let archive = path.with_extension("orders");
    let rows = 36000;
    let times = (0..rows).map(|i| i as u32 * 60_000).collect::<Vec<_>>();
    let mut columns = vec![("offset", Arc::new(UInt32Array::from(times)) as ArrayRef)];
    for name in ["open", "high", "low", "close"] {
        let values = (0..rows)
            .map(|i| (100 + (i % 120) as i64) * 100_000_000)
            .collect::<Vec<_>>();
        columns.push((name, Arc::new(Int64Array::from(values))));
    }
    columns.push((
        "volume",
        Arc::new(arrow_array::UInt64Array::from(vec![100_000_000_000; rows])),
    ));
    let mut batch = RecordBatch::try_from_iter(columns)?;
    batch
        .schema_metadata_mut()
        .insert("bar_interval_ms", "60000".to_string());
    batch
        .schema_metadata_mut()
        .insert("row_group_bases_ms", "[0]".to_string());
    let mut writer = ArrowWriter::try_new(File::create_new(&path)?, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    let symbols = vec!["A".into(), "B".into()];
    let key = RunKey {
        symbol: "ALL".into(),
        fast: 20,
        slow: 50,
        quantity_lots: 100,
    };
    let store = ResultStore::new(64 * results::MIB, std::time::Duration::ZERO);
    let run = |summary, scratch| -> Result<ChartRun> {
        let sources = symbols
            .iter()
            .map(|_| candles::Source::open(&path, (0, i64::MAX)))
            .collect::<Result<Vec<_>>>()?;
        let capture = if summary { None } else {
            let (bytes, spare) = capture_bytes(&sources, &symbols);
            Some(store.reserve(bytes)?.with_spare(spare))
        };
        replay(sources, &symbols, &key, capture, scratch)
    };
    let original = run(false, OrderStorage::Full)?;
    assert!(original.summary.fills > 1024);
    for storage in [
        OrderStorage::Compact(&archive),
        OrderStorage::Background(&archive),
        OrderStorage::Slots(&archive),
    ] {
        for summary in [false, true] {
            let compact = run(summary, storage)?;
            assert!(!archive.exists());
            assert_eq!(
                serde_json::to_vec(&original.summary)?,
                serde_json::to_vec(&compact.summary)?
            );
            assert_eq!(original.positions, compact.positions);
            if !summary {
                assert_eq!(original.equity, compact.equity);
                assert_eq!(original.series.len(), compact.series.len());
                for (a, b) in original.series.iter().zip(&compact.series) {
                    assert_eq!(a.signals, b.signals);
                    assert_eq!(serde_json::to_vec(&a.fills)?, serde_json::to_vec(&b.fills)?);
                    for (x, y) in [(&a.fast, &b.fast), (&a.slow, &b.slow)] {
                        assert!(
                            x.iter()
                                .map(|f| f.to_bits())
                                .eq(y.iter().map(|f| f.to_bits()))
                        );
                    }
                }
            }
        }
    }
    // The reservation covers the whole capture, including grown fill lists.
    let mut stored = StoredRun { symbols: symbols.clone(), result: original };
    let actual = stored.allocated_bytes();
    let charge = stored.result.charge.as_mut().unwrap();
    assert!(charge.bytes() >= actual);
    charge.settle(actual)?;
    store.insert("run".into(), stored, actual);
    assert_eq!(store.usage(), results::Usage { runs: 1, used: actual, evicted: 0 });

    // A budget with no room for fills stops the replay and frees its reservation.
    let sources = symbols
        .iter()
        .map(|_| candles::Source::open(&path, (0, i64::MAX)))
        .collect::<Result<Vec<_>>>()?;
    let (bytes, spare) = capture_bytes(&sources, &symbols);
    let tight = ResultStore::new(bytes - spare, std::time::Duration::ZERO);
    let capture = tight.reserve(bytes - spare)?;
    let error = replay(sources, &symbols, &key, Some(capture), OrderStorage::Full).err().unwrap();
    assert!(error.to_string().contains("BTE_CHART_RESULT_MB"), "{error}");
    assert_eq!(tight.usage(), results::Usage { runs: 0, used: 0, evicted: 0 });
    fs::remove_file(path)?;
    Ok(())
}
