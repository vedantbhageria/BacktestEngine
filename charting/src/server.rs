//! The HTTP routes used by the dashboard. This file only translates between
//! HTTP and the managers.

use anyhow::{Context, Result, anyhow};
use serde::Serialize;
use std::net::TcpListener;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use crate::chart_pages::{self, PageRequest};
use crate::control_panel::RunRequest;
use crate::http::{self, Reply, Request};
use crate::run_manager::RunManager;
use crate::stage::{At, Failure, Stage, Staged};

const JSON: &str = "application/json";

/// Built into the program, so the dashboard always matches its engine.
const WEB: [(&str, &str, &[u8]); 13] = [
    ("index.html", "text/html; charset=utf-8", include_bytes!("../web/index.html")),
    ("style.css", "text/css; charset=utf-8", include_bytes!("../web/style.css")),
    ("app.js", "text/javascript; charset=utf-8", include_bytes!("../web/app.js")),
    ("workspace.js", "text/javascript; charset=utf-8", include_bytes!("../web/workspace.js")),
    ("chart.js", "text/javascript; charset=utf-8", include_bytes!("../web/chart.js")),
    ("account.js", "text/javascript; charset=utf-8", include_bytes!("../web/account.js")),
    ("saved.js", "text/javascript; charset=utf-8", include_bytes!("../web/saved.js")),
    ("candles.js", "text/javascript; charset=utf-8", include_bytes!("../web/candles.js")),
    ("engine.js", "text/javascript; charset=utf-8", include_bytes!("../web/engine.js")),
    ("format.js", "text/javascript; charset=utf-8", include_bytes!("../web/format.js")),
    ("renderer.js", "text/javascript; charset=utf-8", include_bytes!("../web/renderer.js")),
    ("icon.svg", "image/svg+xml", include_bytes!("../web/icon.svg")),
    ("arrow.js", "text/javascript; charset=utf-8", include_bytes!("../web/arrow.js")),
];

impl Reply {
    fn ok(kind: &'static str, body: Vec<u8>) -> Self { Self { status: 200, kind, body } }
    fn error(status: u16, message: &str, stage: Option<Stage>) -> Self {
        Self { status, kind: JSON, body: serde_json::json!({ "error": message, "stage": stage }).to_string().into_bytes() }
    }
}

pub fn listen(address: &str) -> Result<TcpListener> {
    TcpListener::bind(address).with_context(|| format!("Cannot listen on app.listen {address}"))
}

pub fn serve(runs: Arc<RunManager>, listener: &TcpListener) -> ! {
    http::serve(listener, move |request| {
        // A bug in one request must not end the conversation.
        catch_unwind(AssertUnwindSafe(|| route(&runs, request)))
            .unwrap_or_else(|_| Reply::error(500, "Internal engine error. See the engine log", None))
    })
}

fn route(runs: &RunManager, request: &Request) -> Reply {
    let query = Query(form_urlencoded::parse(request.query.as_bytes()).into_owned().collect());
    let result = match (&*request.method, &*request.path) {
        ("GET", "/api/symbols") => serde_json::to_vec(&runs.data.symbols()).at(Stage::Data).map(|body| Reply::ok(JSON, body)),
        ("GET", "/api/settings") => serde_json::to_vec(&runs.panel.settings).at(Stage::Settings).map(|body| Reply::ok(JSON, body)),
        ("GET", "/api/runs") => json(runs.saved.list()),
        ("GET", "/api/run") => json(runs.reopen(query.text("run_id").unwrap_or_default())),
        ("GET", "/api/account") => json(query.number("candle").and_then(|candle|
            runs.account_at(query.text("run_id").unwrap_or_default(), candle.context("candle is missing")?))),
        ("GET", "/api/chart") => page_request(&query).at(Stage::Settings)
            .and_then(|page| chart_pages::build(&runs.results, &page).at(Stage::Charts))
            .map(|body| Reply::ok("application/vnd.apache.arrow.file", body)),
        ("POST", "/api/backtest") => {
            // Other sites cannot send this header, so they cannot start runs.
            if request.header("X-Backtest-Request") != Some("run") {
                return Reply::error(403, "backtest request header required", None);
            }
            run_request(&query).at(Stage::Settings).and_then(|run| runs.start(run)).map(|body| Reply::ok(JSON, body))
        }
        (_, "/api/symbols" | "/api/settings" | "/api/runs" | "/api/run" | "/api/account" | "/api/chart" | "/api/backtest") =>
            return Reply::error(405, "Method not allowed", None),
        ("GET", path) => return web_file(runs, path),
        _ => return Reply::error(404, "Not found", None),
    };
    result.unwrap_or_else(|Failure { stage, error }| {
        let status = if stage == Stage::Queue { 503 } else { 400 }; // the same request can succeed later
        Reply::error(status, &format!("{error:#}"), Some(stage))
    })
}

/// An answer about a finished run.
fn json(answer: Result<impl Serialize>) -> Staged<Reply> {
    answer.and_then(|answer| Ok(Reply::ok(JSON, serde_json::to_vec(&answer)?))).at(Stage::Results)
}

fn web_file(runs: &RunManager, path: &str) -> Reply {
    let name = if path == "/" { "index.html" } else { &path[1..] };
    let Some(&(name, kind, built_in)) = WEB.iter().find(|(file, ..)| *file == name) else {
        return Reply::error(404, "Not found", None);
    };
    let folder = &runs.panel.settings.app.web_folder;
    if folder.as_os_str().is_empty() { return Reply::ok(kind, built_in.to_vec()); }
    match std::fs::read(folder.join(name)) {
        Ok(body) => Reply::ok(kind, body),
        Err(error) => Reply::error(404, &format!("app.web_folder {}: {error}", folder.join(name).display()), None),
    }
}

struct Query(Vec<(String, String)>);

impl Query {
    fn text(&self, name: &str) -> Option<&str> {
        self.0.iter().find(|(key, value)| key == name && !value.is_empty()).map(|(_, value)| value.as_str())
    }
    fn number<T: std::str::FromStr>(&self, name: &str) -> Result<Option<T>> {
        self.text(name).map(|value| value.parse().map_err(|_| anyhow!("invalid {name}"))).transpose()
    }
}

fn run_request(query: &Query) -> Result<RunRequest> {
    Ok(RunRequest {
        symbol: query.text("symbol").map(str::to_owned),
        fast: query.number("fast")?, slow: query.number("slow")?, quantity_lots: query.number("lots")?,
        start_date: query.text("start_date").unwrap_or_default().into(), end_date: query.text("end_date").unwrap_or_default().into(),
        summary_only: query.number("summary_only").map_err(|_| anyhow!("summary_only must be true or false"))?.unwrap_or(false),
    })
}

fn page_request(query: &Query) -> Result<PageRequest> {
    Ok(PageRequest {
        run_id: query.text("run_id").unwrap_or_default().into(), symbol: query.text("symbol").unwrap_or_default().into(),
        days: query.number("days")?.unwrap_or(7), offset: query.number("offset")?.unwrap_or(0), rows: query.number("rows")?.unwrap_or(0),
    })
}
