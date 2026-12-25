//! The HTTP routes used by the dashboard. This file only translates between
//! HTTP and the managers.

use anyhow::{Context, Result, anyhow};
use std::io::Cursor;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use tiny_http::{Header, Method, Request, Response, Server};
use crate::chart_pages::{self, PageRequest};
use crate::control_panel::RunRequest;
use crate::run_manager::{RunManager, log};
use crate::stage::{At, Failure, Stage};

const MAX_REQUESTS: usize = 64;
const JSON: &str = "application/json";

/// Built into the program, so the dashboard always matches its engine.
const WEB: [(&str, &str, &[u8]); 11] = [
    ("index.html", "text/html; charset=utf-8", include_bytes!("../web/index.html")),
    ("style.css", "text/css; charset=utf-8", include_bytes!("../web/style.css")),
    ("app.js", "text/javascript; charset=utf-8", include_bytes!("../web/app.js")),
    ("workspace.js", "text/javascript; charset=utf-8", include_bytes!("../web/workspace.js")),
    ("chart.js", "text/javascript; charset=utf-8", include_bytes!("../web/chart.js")),
    ("candles.js", "text/javascript; charset=utf-8", include_bytes!("../web/candles.js")),
    ("engine.js", "text/javascript; charset=utf-8", include_bytes!("../web/engine.js")),
    ("format.js", "text/javascript; charset=utf-8", include_bytes!("../web/format.js")),
    ("renderer.js", "text/javascript; charset=utf-8", include_bytes!("../web/renderer.js")),
    ("icon.svg", "image/svg+xml", include_bytes!("../web/icon.svg")),
    ("arrow.js", "text/javascript; charset=utf-8", include_bytes!("../web/arrow.js")),
];

struct Reply { status: u16, kind: &'static str, body: Vec<u8> }

impl Reply {
    fn ok(kind: &'static str, body: Vec<u8>) -> Self { Self { status: 200, kind, body } }
    fn error(status: u16, message: &str, stage: Option<Stage>) -> Self {
        Self { status, kind: JSON, body: serde_json::json!({ "error": message, "stage": stage }).to_string().into_bytes() }
    }
}

pub fn listen(address: &str) -> Result<Server> {
    Server::http(address).map_err(|error| anyhow!("{error}")).with_context(|| format!("Cannot listen on app.listen {address}"))
}

pub fn serve(runs: Arc<RunManager>, server: Server) -> Result<()> {
    let active = Arc::new(AtomicUsize::new(0));
    loop {
        let request = server.recv().context("HTTP server stopped")?;
        if active.fetch_add(1, Ordering::Relaxed) >= MAX_REQUESTS {
            active.fetch_sub(1, Ordering::Relaxed);
            respond(request, Reply::error(503, "Too many outstanding requests", None), Instant::now());
            continue;
        }
        let (runs, active) = (runs.clone(), active.clone());
        std::thread::spawn(move || {
            let started = Instant::now();
            // A bug in one request must not take down the others.
            let reply = catch_unwind(AssertUnwindSafe(|| route(&runs, &request)))
                .unwrap_or_else(|_| Reply::error(500, "Internal engine error. See the engine log", None));
            active.fetch_sub(1, Ordering::Relaxed);
            respond(request, reply, started);
        });
    }
}

fn respond(request: Request, reply: Reply, started: Instant) {
    let header = |name: &str, value: &str| Header::from_bytes(name, value).expect("Valid header");
    let size = reply.body.len();
    let response = Response::new(reply.status.into(), vec![
        header("Content-Type", reply.kind), header("Cache-Control", "no-store"), header("X-Content-Type-Options", "nosniff"),
        header("Content-Security-Policy", "default-src 'self'"),
        header("Server-Timing", &format!("engine;dur={:.3}", started.elapsed().as_secs_f64() * 1000.0)),
    ], Cursor::new(reply.body), Some(size), None).with_chunked_threshold(usize::MAX);
    if let Err(error) = request.respond(response) { log("http", "closed early", error); }
}

fn route(runs: &RunManager, request: &Request) -> Reply {
    let (path, query) = request.url().split_once('?').unwrap_or((request.url(), ""));
    let query = Query(form_urlencoded::parse(query.as_bytes()).into_owned().collect());
    let result = match (request.method(), path) {
        (Method::Get, "/api/symbols") => serde_json::to_vec(&runs.data.symbols()).at(Stage::Data).map(|body| Reply::ok(JSON, body)),
        (Method::Get, "/api/settings") => serde_json::to_vec(&runs.panel.settings).at(Stage::Settings).map(|body| Reply::ok(JSON, body)),
        (Method::Get, "/api/chart") => page_request(&query).at(Stage::Settings)
            .and_then(|page| chart_pages::build(&runs.results, &page).at(Stage::Charts))
            .map(|body| Reply::ok("application/vnd.apache.arrow.file", body)),
        (Method::Post, "/api/backtest") => {
            // Other sites cannot send this header, so they cannot start runs.
            if !request.headers().iter().any(|h| h.field.equiv("X-Backtest-Request") && h.value == "run") {
                return Reply::error(403, "backtest request header required", None);
            }
            run_request(&query).at(Stage::Settings).and_then(|run| runs.start(run)).map(|body| Reply::ok(JSON, body))
        }
        (_, "/api/symbols" | "/api/settings" | "/api/chart" | "/api/backtest") => return Reply::error(405, "Method not allowed", None),
        (Method::Get, _) => return web_file(runs, path),
        _ => return Reply::error(404, "Not found", None),
    };
    result.unwrap_or_else(|Failure { stage, error }| Reply::error(400, &format!("{error:#}"), Some(stage)))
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
