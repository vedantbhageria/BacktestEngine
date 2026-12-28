//! Backtest Engine: one local program behind the dashboard.
//!
//!   backtest.toml -> control panel -> run manager -> data manager
//!                                                 -> strategy manager -> replay
//!                                                 -> result store -> chart pages
//!                                                 -> saved runs on disk
//!
//! `server` exposes the run manager to the dashboard over local HTTP.

use anyhow::Result;
use std::io::{Read, Write};

mod account_history;
mod chart_pages;
mod control_panel;
mod data_manager;
mod ema_crossover;
mod http;
mod recorder;
mod replay;
mod results;
mod run_manager;
mod sandbox_builder;
mod saved_runs;
mod server;
mod stage;
mod strategy_manager;

fn main() -> Result<()> {
    let panel = control_panel::ControlPanel::from_args(std::env::args().skip(1))?;
    run_manager::log("startup", "settings", serde_json::to_string(&panel.settings)?);
    if panel.exit_with_parent {
        std::thread::spawn(|| {
            let _ = std::io::stdin().read_to_end(&mut Vec::new());
            std::process::exit(0);
        });
    }
    let data = data_manager::DataManager::open(&panel.settings.data)?;
    let listener = server::listen(&panel.settings.app.listen)?;
    let address = listener.local_addr()?;
    run_manager::log("startup", "data", format_args!("{} instruments", data.symbols().len()));
    // The desktop app waits for this line and opens its address.
    println!("Backtest engine ready at http://{address}/");
    std::io::stdout().flush()?;
    server::serve(std::sync::Arc::new(run_manager::RunManager::new(panel, data)), &listener)
}
