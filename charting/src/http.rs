//! A small HTTP/1.1 server for this computer only.
//!
//! Every connection has its own thread, which answers that connection's
//! requests in order. A browser opens a connection for each request that runs
//! at the same time, so charts still load while a backtest is running.
//! Browsers also keep connections open that they do not use, and with a shared
//! pool of threads a few of those could hold up all the others.

use anyhow::{Context, Result, bail, ensure};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};
use crate::run_manager::log;

/// A window uses at most six.
const MAX_CONNECTIONS: usize = 256;
const MAX_REQUEST_BYTES: u64 = 16_384;

pub struct Request { pub method: String, pub path: String, pub query: String, headers: Vec<(String, String)>, keep_open: bool }

pub struct Reply { pub status: u16, pub kind: &'static str, pub body: Vec<u8> }

/// Answers requests until the program ends.
pub fn serve(listener: &TcpListener, answer: impl Fn(&Request) -> Reply + Send + Sync + 'static) -> ! {
    let answer = Arc::new(answer);
    loop {
        let connection = match listener.accept() {
            Ok((connection, _)) => connection,
            Err(error) => {
                log("http", "not accepted", error);
                std::thread::sleep(Duration::from_millis(50)); // the cause can last, such as too many open files
                continue;
            }
        };
        // Every open connection holds a copy of `answer`.
        if Arc::strong_count(&answer) > MAX_CONNECTIONS { log("http", "refused", "too many open connections"); continue; }
        let answer = answer.clone();
        let thread = std::thread::Builder::new().spawn(move || {
            if let Err(error) = converse(&connection, &*answer) { log("http", "closed early", format_args!("{error:#}")); }
        });
        if let Err(error) = thread { log("http", "refused", error); }
    }
}

fn converse(connection: &TcpStream, answer: &impl Fn(&Request) -> Reply) -> Result<()> {
    connection.set_nodelay(true)?; // a reply must not wait for more to send
    let (mut reader, mut writer) = (BufReader::new(connection), BufWriter::new(connection));
    // Between two requests, the other side may simply leave.
    while reader.fill_buf().is_ok_and(|bytes| !bytes.is_empty()) {
        let request = Request::read(&mut reader);
        let started = Instant::now();
        let reply = match &request {
            Ok(request) => answer(request),
            Err(error) => Reply { status: 400, kind: "text/plain; charset=utf-8", body: format!("{error:#}").into_bytes() },
        };
        let keep_open = request.as_ref().is_ok_and(|request| request.keep_open);
        write!(writer, "HTTP/1.1 {} \r\nContent-Type: {}\r\nContent-Length: {}\r\n{}Cache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n\
            Content-Security-Policy: default-src 'self'\r\nServer-Timing: engine;dur={:.3}\r\n\r\n",
            reply.status, reply.kind, reply.body.len(), if keep_open { "" } else { "Connection: close\r\n" }, started.elapsed().as_secs_f64() * 1000.0)?;
        if !request.is_ok_and(|request| request.method == "HEAD") { writer.write_all(&reply.body)?; }
        writer.flush()?;
        if !keep_open { break; }
    }
    Ok(())
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(key, _)| key.eq_ignore_ascii_case(name)).map(|(_, value)| value.as_str())
    }

    fn read(connection: &mut impl BufRead) -> Result<Self> {
        let mut limited = connection.take(MAX_REQUEST_BYTES);
        let mut line = || -> Result<String> {
            let mut line = String::new();
            limited.read_line(&mut line)?;
            Ok(line.strip_suffix("\r\n").context("The request is incomplete or too long")?.to_owned())
        };
        let first = line()?;
        let mut words = first.split(' ');
        let (Some(method), Some(target), Some(version @ ("HTTP/1.1" | "HTTP/1.0")), None) = (words.next(), words.next(), words.next(), words.next())
            else { bail!("This is not an HTTP request") };
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let mut request = Self { method: method.into(), path: path.into(), query: query.into(), headers: Vec::new(), keep_open: false };
        loop {
            let header = line()?;
            if header.is_empty() { break; }
            let (name, value) = header.split_once(':').context("The request has an invalid header")?;
            request.headers.push((name.into(), value.trim().into()));
        }
        ensure!(request.header("Transfer-Encoding").is_none() && request.header("Content-Length").is_none_or(|length| length == "0"), "Requests cannot have a body here");
        request.keep_open = version == "HTTP/1.1" && !request.header("Connection").is_some_and(|value| value.eq_ignore_ascii_case("close"));
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;
    use std::net::SocketAddr;
    use std::sync::{Barrier, Mutex, mpsc};

    fn start(answer: impl Fn(&Request) -> Reply + Send + Sync + 'static) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        std::thread::spawn(move || serve(&listener, answer));
        address
    }

    fn describe(request: &Request) -> Reply {
        assert_ne!(request.path, "/crash");
        let body = format!("{} {} {} {:?}", request.method, request.path, request.query, request.header("X-Name")).into_bytes();
        Reply { status: 200, kind: "text/plain", body: if request.path == "/large" { vec![b'a'; 32 << 20] } else { body } }
    }

    fn connect(address: SocketAddr) -> BufReader<TcpStream> {
        let connection = TcpStream::connect(address).unwrap();
        connection.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        BufReader::new(connection)
    }

    /// The head and body of the reply, or None when the connection closes without one.
    fn ask(connection: &mut BufReader<TcpStream>, request: &str) -> Option<(String, String)> {
        connection.get_mut().write_all(request.as_bytes()).ok()?;
        let mut head = String::new();
        while !head.ends_with("\r\n\r\n") { if connection.read_line(&mut head).ok()? == 0 { return None; } }
        let length = head.lines().find_map(|line| line.strip_prefix("Content-Length: ")).unwrap().parse().unwrap();
        let mut body = vec![0; if request.starts_with("HEAD") { 0 } else { length }];
        connection.read_exact(&mut body).unwrap();
        Some((head, String::from_utf8(body).unwrap()))
    }

    fn is_closed(connection: &mut BufReader<TcpStream>) -> bool {
        match connection.read(&mut [0]) { Ok(count) => count == 0, Err(error) => error.kind() == ErrorKind::ConnectionReset }
    }

    #[test]
    fn connections_opened_together_are_all_answered_while_they_stay_open() {
        let address = start(describe);
        let together = Barrier::new(60);
        std::thread::scope(|scope| for number in 0..60 {
            let together = &together;
            scope.spawn(move || {
                together.wait();
                let mut connection = connect(address);
                for turn in 0..3 {
                    let (head, body) = ask(&mut connection, &format!("GET /{number}?turn={turn} HTTP/1.1\r\nx-name: a:b \r\n\r\n")).unwrap();
                    assert!(head.starts_with("HTTP/1.1 200 \r\n") && !head.contains("Connection: close"));
                    assert_eq!(body, format!("GET /{number} turn={turn} Some(\"a:b\")"));
                    together.wait(); // nobody leaves before everyone has an answer
                }
            });
        });
    }

    #[test]
    fn a_long_request_holds_up_no_other() {
        let (finish, wait) = mpsc::channel::<()>();
        let wait = Mutex::new(wait);
        let address = start(move |request| { if request.path == "/long" { wait.lock().unwrap().recv().unwrap(); } describe(request) });
        std::thread::scope(|scope| {
            let long = scope.spawn(|| ask(&mut connect(address), "GET /long HTTP/1.1\r\n\r\n").unwrap().1);
            for _ in 0..20 { assert_eq!(ask(&mut connect(address), "GET /short HTTP/1.1\r\n\r\n").unwrap().1, "GET /short  None"); }
            assert!(!long.is_finished());
            finish.send(()).unwrap();
            assert_eq!(long.join().unwrap(), "GET /long  None");
        });
    }

    #[test]
    fn unusual_requests_only_affect_their_own_connection() {
        let address = start(describe);
        let mut usual = connect(address);
        let long = format!("GET / HTTP/1.1\r\nX-Name: {}\r\n\r\n", "a".repeat(20_000));
        for (request, status, stays_open) in [
            ("POST /run HTTP/1.1\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n", 200, true), ("HEAD / HTTP/1.1\r\n\r\n", 200, true),
            ("GET / HTTP/1.1\r\nconnection: Close\r\n\r\n", 200, false), ("GET / HTTP/1.0\r\n\r\n", 200, false),
            ("GET /\r\n\r\n", 400, false), ("GET / HTTP/2\r\n\r\n", 400, false), ("GET / extra HTTP/1.1\r\n\r\n", 400, false), ("\u{16}\u{3}\u{1}\r\n", 400, false),
            ("GET / HTTP/1.1\r\nno colon\r\n\r\n", 400, false), ("POST / HTTP/1.1\r\nContent-Length: 2\r\n\r\nhi", 400, false),
            ("POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n", 400, false), (&long, 400, false),
        ] {
            let mut connection = connect(address);
            // Closing in the middle of a long request can take its answer along.
            if let Some((head, _)) = ask(&mut connection, request) {
                assert!(head.starts_with(&format!("HTTP/1.1 {status} \r\n")), "{request}: {head}");
                assert_eq!(head.contains("Connection: close"), !stays_open, "{request}");
            } else { assert_eq!(request, long); }
            if stays_open { assert_eq!(ask(&mut connection, "GET /next HTTP/1.1\r\n\r\n").unwrap().1, "GET /next  None", "{request}"); }
            else { assert!(is_closed(&mut connection), "{request}"); }
        }
        // Leaving halfway, or a crash while answering.
        connect(address).get_mut().write_all(b"GET / HT").unwrap();
        assert!(ask(&mut connect(address), "GET /crash HTTP/1.1\r\n\r\n").is_none());
        assert_eq!(ask(&mut usual, "GET /usual HTTP/1.1\r\n\r\n").unwrap().1, "GET /usual  None");
    }

    #[test]
    fn closed_connections_make_room_for_new_ones() {
        let address = start(describe);
        let mut open = (0..MAX_CONNECTIONS).map(|_| connect(address)).collect::<Vec<_>>();
        for connection in &mut open { assert!(ask(connection, "GET / HTTP/1.1\r\n\r\n").is_some()); }
        // A reader that takes nothing of its reply counts until it leaves.
        let mut slow = open.pop().unwrap();
        slow.get_mut().write_all(b"GET /large HTTP/1.1\r\n\r\n").unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert!(is_closed(&mut connect(address)));
        drop(slow);
        let began = Instant::now();
        open.push(loop {
            let mut connection = connect(address);
            if ask(&mut connection, "GET / HTTP/1.1\r\n\r\n").is_some() { break connection; }
            assert!(began.elapsed() < Duration::from_secs(10));
        });
        assert!(is_closed(&mut connect(address)));
        open.truncate(100);
        let began = Instant::now();
        while ask(&mut connect(address), "GET / HTTP/1.1\r\n\r\n").is_none() { assert!(began.elapsed() < Duration::from_secs(10)); }
        for connection in &mut open { assert!(ask(connection, "GET / HTTP/1.1\r\n\r\n").is_some()); }
    }
}
