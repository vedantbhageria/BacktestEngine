//! BTE-4. Compile with --cfg slots, or with --cfg baseline to keep every order in memory.
//! The other two modes only compile against commit 755de2a.
use backtest_engine::{
    event_engine::*,
    history::Bar,
    indicator_plan::*,
    margin::MarginModel,
    market::{MarketDefinition, MarketRegistry},
    order::*,
    portfolio::*,
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    time::Instant,
};
struct Count;
static LIVE: AtomicUsize = AtomicUsize::new(0);
#[global_allocator]
static ALLOC: Count = Count;
unsafe impl GlobalAlloc for Count {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            LIVE.fetch_add(l.size(), Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size(), Relaxed);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        let q = unsafe { System.realloc(p, l, n) };
        if !q.is_null() {
            LIVE.fetch_add(n.wrapping_sub(l.size()), Relaxed);
        }
        q
    }
}
#[cfg(windows)]
fn peak() -> usize {
    #[link(name = "psapi")]
    unsafe extern "system" {
        fn GetProcessMemoryInfo(handle: isize, info: *mut u8, size: u32) -> i32;
    }
    #[repr(C)]
    struct Metrics {
        size: u32,
        faults: u32,
        values: [usize; 8],
    }
    let size = size_of::<Metrics>() as u32;
    let mut info = Metrics {
        size,
        faults: 0,
        values: [0; 8],
    };
    assert_ne!(
        unsafe { GetProcessMemoryInfo(-1, (&mut info as *mut Metrics).cast(), size) },
        0
    );
    info.values[0]
}
#[cfg(not(windows))]
fn peak() -> usize {
    0
}
struct Driver {
    width: usize,
    hash: u64,
    rejected: usize,
    callbacks: u64,
}
const ID: InstrumentId = InstrumentId::new(0, 0);
impl Strategy for Driver {
    fn on_snapshot(&mut self, _: &SnapshotView<'_>, a: &mut OrderActions<'_>) {
        for _ in 0..self.width {
            a.submit(OrderRequest {
                instrument: ID,
                side: Side::Buy,
                quantity_lots: 2,
                kind: OrderKind::Market,
            })
            .unwrap();
        }
    }
    fn on_order_update(&mut self, u: &OrderUpdate, _: &mut OrderActions<'_>) {
        self.callbacks += 1;
        self.rejected += usize::from(u.order.status == OrderStatus::Rejected);
        for x in [
            u.order.id.value(),
            u.report.sequence,
            u.report.timestamp_ns as u64,
            u.order.status as u64,
            u.order.filled_lots,
            u.order.filled_notional_ticks as u64,
        ] {
            self.hash = (self.hash ^ x).wrapping_mul(1099511628211);
        }
    }
}
fn main() {
    let args: Vec<_> = std::env::args().collect();
    let width: usize = args[1].parse().unwrap();
    let n: usize = args[2].parse().unwrap();
    assert!(width > 0 && n.is_multiple_of(width));
    let registry = MarketRegistry::new(vec![
        MarketDefinition::new("test", vec!["X".into()]).unwrap(),
    ])
    .unwrap();
    let config = PortfolioConfig {
        accounts: vec![CollateralAccount {
            name: "cash".into(),
            currency: "USD".into(),
            money_scale: 100,
            initial_cash: 1_000_000_000_000,
            mode: CollateralMode::Cross,
        }],
        models: vec![MarginModel::CashSpot],
        groups: vec![],
        instruments: vec![InstrumentRisk {
            instrument: ID,
            account: 0,
            model: 0,
            price_tick: 1.,
            tick_lot_value: 1,
            fee_bps: 10,
            market_order_buffer_bps: 600,
        }],
    };
    let mut e = CentralEventEngine::with_portfolio(
        &registry,
        1,
        Driver {
            width,
            hash: 0,
            rejected: 0,
            callbacks: 0,
        },
        config,
    )
    .unwrap();
    #[cfg(slots)]
    e.enable_slot_orders(std::path::Path::new(&args[3]))
        .unwrap();
    #[cfg(background)]
    e.enable_async_compact_orders(std::path::Path::new(&args[3]))
        .unwrap();
    #[cfg(not(any(baseline, background, slots)))]
    e.enable_compact_orders(std::path::Path::new(&args[3]))
        .unwrap();
    let plan = IndicatorPlan::new(vec![IndicatorRequest {
        spec: IndicatorSpec::Ema(3.try_into().unwrap()),
        usage: IndicatorUsage::Strategy,
    }])
    .unwrap();
    let mut p = IndicatorProducer::new(&plan, &registry);
    let mut batch = SnapshotBatch::new(1, 1);
    let mut ids = Vec::with_capacity(width);
    let mut first = None;
    let start = Instant::now();
    for i in 1..=n / width {
        let t = i as i64;
        let price = 100 + t % 11;
        let x = price as f64;
        p.fill(
            &mut batch,
            t,
            [(
                ID,
                Bar {
                    timestamp_ns: t,
                    open: x,
                    high: x,
                    low: x,
                    close: x,
                    volume: 1000.,
                },
            )]
            .into_iter(),
        )
        .unwrap();
        e.process(&mut batch).unwrap();
        while let Some(OrderCommand::Submit { order_id, .. }) = e.next_order_command().unwrap() {
            ids.push(order_id);
        }
        assert_eq!(ids.len(), width);
        for id in ids.drain(..) {
            let kind = match id.value() % 4 {
                0 => ReportKind::Rejected(RejectionReason::Venue),
                1 => ReportKind::Cancelled,
                2 => {
                    e.process_simulated_order_update(
                        id,
                        t,
                        ReportKind::Fill(Fill {
                            quantity_lots: 1,
                            price_ticks: price,
                        }),
                    )
                    .unwrap();
                    ReportKind::Fill(Fill {
                        quantity_lots: 1,
                        price_ticks: price + 1,
                    })
                }
                _ => ReportKind::Fill(Fill {
                    quantity_lots: 2,
                    price_ticks: price,
                }),
            };
            let u = e
                .process_simulated_order_update(id, t, kind)
                .unwrap()
                .unwrap();
            if first.is_none() {
                first = Some(u);
            }
        }
        let count = i * width;
        if [10000, 100000, 1000000, 10000000].contains(&count) || count == n {
            #[cfg(not(baseline))]
            e.flush_order_archive().unwrap();
            let elapsed = start.elapsed().as_secs_f64();
            let a = e.portfolio().unwrap().account(0).unwrap();
            let d = e.strategy();
            #[cfg(not(baseline))]
            {
                assert_eq!(e.order_counts(), (count, d.rejected));
                assert!(e.orders().is_empty());
            }
            let bytes = if cfg!(baseline) {
                0
            } else {
                std::fs::metadata(&args[3]).unwrap().len()
            };
            println!(
                "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                if cfg!(baseline) {
                    "original"
                } else if cfg!(slots) {
                    "slots"
                } else if cfg!(background) {
                    "async"
                } else {
                    "compact"
                },
                width,
                count,
                elapsed,
                LIVE.load(Relaxed),
                peak(),
                bytes,
                d.hash,
                d.callbacks,
                d.rejected,
                a.cash,
                a.equity().unwrap(),
                a.fees,
                a.realized_pnl,
                e.portfolio().unwrap().quantity_lots(0).unwrap()[0]
            );
        }
    }
    let old = first.unwrap();
    #[cfg(not(baseline))]
    assert_eq!(e.lookup_order(old.order.id).unwrap(), old.order);
    assert_eq!(e.process_order_report(old.report), Ok(None));
    assert_eq!(
        e.process_order_report(ExecutionReport {
            kind: ReportKind::Expired,
            ..old.report
        }),
        Err(OrderError::ConflictingReport)
    );
}
