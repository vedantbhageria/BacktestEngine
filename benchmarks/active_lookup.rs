//! Compares order storage that the engine no longer has, so it needs commit 755de2a,
//! where src/portfolio.rs includes this file. Run it there via
//! cargo test --release profile_active_lookup -- --ignored --nocapture
use super::*;
use crate::market::MarketDefinition;
use crate::order::OrderEngine;
use std::hint::black_box;
use std::time::Instant;

fn nanos(mut operation: impl FnMut(usize), width: usize) -> f64 {
    let iterations = 500_000 / width;
    let start = Instant::now();
    for _ in 0..iterations {
        for i in 0..width {
            operation(black_box(i));
        }
    }
    start.elapsed().as_nanos() as f64 / (iterations * width) as f64
}

#[test]
#[ignore = "release microbenchmark"]
fn profile_active_lookup() {
    let reg = MarketRegistry::new(vec![
        MarketDefinition::new("test", vec!["X".into()]).unwrap(),
    ])
    .unwrap();
    let instrument = InstrumentId::new(0, 0);
    let req = OrderRequest {
        instrument,
        side: Side::Buy,
        quantity_lots: 10,
        kind: OrderKind::Market,
    };
    let row = Reservation {
        instrument,
        side: Side::Buy,
        remaining: 10,
        risk_price: 100,
        cash_per_lot: 100,
        fee_per_lot: 1,
    };
    let path = std::env::temp_dir().join(format!("bte-profile-{}.bin", std::process::id()));
    for width in [1, 100, 1024] {
        for mode in ["full", "hash", "slots"] {
            let mut orders = OrderEngine::new(&reg);
            let mut reservations = match mode {
                "full" => Reservations::Full(Vec::new()),
                "slots" => {
                    orders.enable_slot_orders(&path).unwrap();
                    Reservations::Slots(crate::active_slots::ActiveSlots::new())
                }
                _ => {
                    orders.enable_compact(&path).unwrap();
                    Reservations::Active(Default::default())
                }
            };
            let ids: Vec<_> = (0..width)
                .map(|i| {
                    reservations.set(i, Some(row));
                    orders.submit(0, req).unwrap()
                })
                .collect();
            for trial in 1..=5 {
                let lookup = nanos(
                    |i| {
                        black_box(orders.order(ids[i]).unwrap());
                    },
                    width,
                );
                let get = nanos(
                    |i| {
                        black_box(reservations.get(i).unwrap());
                    },
                    width,
                );
                let update = nanos(
                    |i| {
                        reservations.set(i, Some(black_box(row)));
                    },
                    width,
                );
                let cycle = nanos(
                    |i| {
                        reservations.set(i, None);
                        reservations.set(i, Some(black_box(row)));
                    },
                    width,
                );
                println!(
                    "PROFILE,{mode},{width},{trial},{lookup:.3},{get:.3},{update:.3},{cycle:.3}"
                );
            }
        }
    }
}

// Cross both index choices while keeping the same writer and ledger math.
// This isolates the order lifecycle from snapshots, indicators, and the simulator.
#[test]
#[ignore = "release lifecycle benchmark"]
fn profile_active_lookup_lifecycle() {
    use crate::order::{OrderCommand, RejectionReason};
    let reg = MarketRegistry::new(vec![
        MarketDefinition::new("test", vec!["X".into()]).unwrap(),
    ])
    .unwrap();
    let instrument = InstrumentId::new(0, 0);
    let request = OrderRequest {
        instrument,
        side: Side::Buy,
        quantity_lots: 2,
        kind: OrderKind::Market,
    };
    let config = PortfolioConfig {
        accounts: vec![CollateralAccount {
            name: "cash".into(),
            currency: "USD".into(),
            money_scale: 100,
            initial_cash: 1_000_000_000,
            mode: CollateralMode::Cross,
        }],
        models: vec![MarginModel::CashSpot],
        groups: vec![],
        instruments: vec![InstrumentRisk {
            instrument,
            account: 0,
            model: 0,
            price_tick: 1.,
            tick_lot_value: 1,
            fee_bps: 10,
            market_order_buffer_bps: 600,
        }],
    };
    let path = std::env::temp_dir().join(format!("bte-lifecycle-{}.bin", std::process::id()));
    let mut expected = None;
    const COUNT: usize = 500_000;
    const WIDTH: usize = 100;
    for trial in 1..=5 {
        for run in 0..4 {
            let mode = (run + trial - 1) % 4;
            let mut orders = OrderEngine::new(&reg);
            let mut portfolio = PortfolioEngine::new(&reg, config.clone()).unwrap();
            if mode & 1 != 0 {
                orders.enable_slot_orders(&path).unwrap();
            } else {
                orders.enable_async_compact(&path).unwrap();
            }
            if mode & 2 != 0 {
                portfolio.slot_reservations();
            } else {
                portfolio.compact_reservations();
            }
            let mut ids = Vec::with_capacity(WIDTH);
            let start = Instant::now();
            for t in 0..(COUNT / WIDTH) as i64 {
                let price = 100 + t % 11;
                portfolio.mark(instrument, price as f64).unwrap();
                for _ in 0..WIDTH {
                    orders.submit(t, request).unwrap();
                }
                while let Some(OrderCommand::Submit { order_id, .. }) = orders.next_command() {
                    portfolio.reserve(order_id, request).unwrap();
                    ids.push(order_id);
                }
                assert_eq!(ids.len(), WIDTH);
                for id in ids.drain(..) {
                    let mut commit = |kind| {
                        let report = orders.simulated_report(id, t, kind).unwrap();
                        let u = orders.preview_at(report, None).unwrap().unwrap();
                        orders.stage_update(&u).unwrap();
                        portfolio.apply_update(&u).unwrap();
                        orders.commit_update(u);
                    };
                    match id.value() % 4 {
                        0 => commit(ReportKind::Rejected(RejectionReason::Venue)),
                        1 => commit(ReportKind::Cancelled),
                        2 => {
                            commit(ReportKind::Fill(Fill {
                                quantity_lots: 1,
                                price_ticks: price,
                            }));
                            commit(ReportKind::Fill(Fill {
                                quantity_lots: 1,
                                price_ticks: price + 1,
                            }));
                        }
                        _ => commit(ReportKind::Fill(Fill {
                            quantity_lots: 2,
                            price_ticks: price,
                        })),
                    }
                }
            }
            orders.flush_archive().unwrap();
            let ns = start.elapsed().as_nanos() as f64 / COUNT as f64;
            let result = (
                *portfolio.account(0).unwrap(),
                portfolio.position(instrument).unwrap(),
                orders.counts(),
            );
            assert_eq!(*expected.get_or_insert(result), result);
            assert_eq!(orders.counts(), (COUNT, COUNT / 4));
            assert!(orders.orders().is_empty());
            let names = ["hash", "slots"];
            println!(
                "LIFECYCLE,{trial},{},{},{ns:.3}",
                names[mode & 1],
                names[mode >> 1]
            );
        }
    }
}
