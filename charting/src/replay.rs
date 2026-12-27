//! Runs one strategy over its candles.
//!
//!   reader thread -> producer thread -> bounded event queue -> this thread
//!   Parquet chunks   opens, candles      blocks of 64           fills, strategy,
//!                    and indicators      timestamps             portfolio

use anyhow::{Result, anyhow, bail, ensure};
use backtest_engine::event_engine::{IndicatorProducer, Strategy};
use backtest_engine::indicator_plan::IndicatorPlan;
use serde::Serialize;
use std::path::Path;
use crate::candles::{CHUNK, INTERVAL_NS};
use crate::control_panel::{OrderStorage, RunPlan};
use crate::data_manager::MarketData;
use crate::recorder::Recorder;
use crate::sandbox_builder;
use crate::stage::{At, Stage, Staged};

#[derive(Debug, Serialize)]
pub struct Summary {
    pub initial_equity: f64,
    pub final_equity: f64,
    pub cash: f64,
    pub open_positions: usize,
    pub realized_pnl: f64,
    pub fees: f64,
    pub signals: usize,
    pub orders: usize,
    pub rejected_orders: usize,
    /// Those of the rejected orders that broke a risk limit.
    pub risk_rejections: usize,
    pub fills: usize,
}

pub struct Replayed { pub data: MarketData, pub recorder: Recorder, pub positions: Vec<f64>, pub summary: Summary }

/// A strategy that reports to a `Recorder`.
pub trait Recorded: Strategy {
    fn recorder(&self) -> &Recorder;
    fn into_recorder(self) -> Recorder;
}

/// `scratch` names a temporary file, used only when orders are archived.
pub fn run<S: Recorded>(plan: &RunPlan, data: MarketData, indicators: &IndicatorPlan, strategy: S, scratch: &Path) -> Staged<Replayed> {
    let (rows, total_bars, instruments) = (data.rows(), data.total_bars(), data.instruments());
    let registry = data.registry().at(Stage::Data)?;
    let sandbox = sandbox_builder::build(&plan.sandbox, &plan.engine, &instruments).at(Stage::Sandbox)?;
    let money_scale = sandbox_builder::money_scale(&plan.sandbox).at(Stage::Sandbox)? as f64;
    let count = indicators.requests().len();
    let (mut engine, mut simulator) = sandbox.create_engine(&registry, count, strategy).at(Stage::Sandbox)?;
    match plan.engine.order_storage {
        OrderStorage::Full => Ok(()),
        OrderStorage::Compact => engine.enable_compact_orders(scratch),
        OrderStorage::Background => engine.enable_async_compact_orders(scratch),
        OrderStorage::Slots => engine.enable_slot_orders(scratch),
    }.at(Stage::Sandbox)?;
    let (mut tx, mut rx) = sandbox.event_channel(instruments.len(), count).map_err(|_| anyhow!("Invalid event queue size")).at(Stage::Sandbox)?;
    let mut producer = IndicatorProducer::new(indicators, &registry);

    let sources = &data.candles;
    std::thread::scope(|scope| -> Staged<()> {
        // A rendezvous lets decoding overlap indicator computation. At most
        // two synchronized chunks are live, even if the simulator falls behind.
        let (send, ready) = std::sync::mpsc::sync_channel(0);
        let reader = scope.spawn(move || -> Result<()> {
            let mut streams = sources.iter().map(|source| source.stream(0, rows)).collect::<Result<Vec<_>>>()?;
            for _ in (0..rows).step_by(CHUNK) {
                let mut batches = vec![Vec::new(); streams.len()];
                for (stream, batch) in streams.iter_mut().zip(&mut batches) { stream.next_chunk(batch)?; }
                if send.send(batches).is_err() { break; }
            }
            Ok(())
        });
        let producing = scope.spawn(move || -> Result<()> {
            for batches in ready {
                // Each candle is two events: its opening price, then the completed bar.
                let events = batches[0].len() * 2;
                let mut index = 0;
                while index < events {
                    tx.publish(|block| {
                        for _ in 0..block.capacity() {
                            if index == events { break; }
                            let row = index / 2;
                            let closing = batches[0][row].timestamp_ns;
                            let opening = closing - INTERVAL_NS;
                            if index % 2 == 0 {
                                let input = instruments.iter().copied().zip(batches.iter().map(|stream| stream[row].open));
                                block.append(|slot| producer.fill_opens(slot, opening, input))?;
                            } else {
                                let input = instruments.iter().copied().zip(batches.iter().map(|stream| stream[row]));
                                block.append(|slot| producer.fill_candles(slot, opening, closing, input))?;
                            }
                            index += 1;
                        }
                        Ok(())
                    }).map_err(|error| anyhow!("Event producer failed: {error:?}"))?;
                }
            }
            Ok(())
        });
        let consumed = (|| -> Result<()> {
            while let Some(result) = rx.receive_mut(|block| engine.process_block_with_simulator(block, &mut simulator)) {
                result?;
                if let Some(error) = &engine.strategy().recorder().error { bail!("{error:#}"); }
            }
            Ok(())
        })();
        // Closing the queue stops both threads when this side failed.
        drop(rx);
        let produced = producing.join().unwrap_or_else(|_| Err(anyhow!("Event producer panicked")));
        let read = reader.join().unwrap_or_else(|_| Err(anyhow!("Candle reader panicked")));
        consumed.at(Stage::Replay)?;
        produced.at(Stage::Replay)?;
        read.at(Stage::Data)
    })?;

    (|| {
        engine.flush_order_archive()?;
        let (orders, rejected_orders) = engine.order_counts();
        let recorder = engine.strategy().recorder();
        ensure!(recorder.is_complete(rows) && engine.stats().opening_events as usize == total_bars
            && engine.stats().events as usize == total_bars * 2, "Incomplete replay");
        let portfolio = engine.portfolio().unwrap();
        let balance = portfolio.account(0).unwrap();
        let money = |value| value as f64 / money_scale;
        let lots = portfolio.quantity_lots(0).unwrap();
        let summary = Summary {
            initial_equity: plan.sandbox.account.starting_cash,
            final_equity: money(balance.equity()?), cash: money(balance.cash),
            open_positions: lots.iter().filter(|&&quantity| quantity != 0).count(),
            realized_pnl: money(balance.realized_pnl), fees: money(balance.fees),
            signals: recorder.signals, orders, rejected_orders, risk_rejections: engine.risk_stops().total(), fills: recorder.fills,
        };
        let positions = lots.iter().map(|&lots| lots as f64 * plan.sandbox.instrument.quantity_lot).collect();
        Ok::<_, anyhow::Error>((summary, positions))
    })().at(Stage::Replay).map(|(summary, positions)| Replayed { data, recorder: engine.into_strategy().into_recorder(), positions, summary })
}
