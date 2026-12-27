//! Saves every live event on a thread of its own.
//!
//! Events go to a plain log first. A Parquet file cannot be read until it is
//! closed, so a crash would lose all of it. A log loses only its last moments.

use anyhow::{Context, Result, ensure};
use backtest_engine::market::MarketRegistry;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fs::{File, TryLockError};
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use crate::convert::{Report, convert};
use crate::event::{BYTES, LiveEvent};
use crate::hub::Inbox;

const MAGIC: &[u8; 8] = b"BTELIVE1";
const DAY_NS: i64 = 86_400_000_000_000;
/// Write at least this often while events keep coming.
const WRITE_BYTES: usize = 1 << 16;
/// How much to keep in memory while the disk refuses writes.
const WAITING_BYTES: usize = 64 << 20;
const RETRY: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy)]
pub struct RecorderSettings {
    /// How often to make sure data is on the disk itself, checked as events
    /// arrive. A power cut can lose what came after the last time. A crash of
    /// this program alone loses less, as the system already has most of it.
    pub sync_every: Duration,
    /// Convert each log to Parquet when its UTC day ends, and at the end.
    pub convert: bool,
    /// Then replace the log with a compressed copy, after comparing the two.
    pub compress: bool,
}

impl Default for RecorderSettings {
    fn default() -> Self { Self { sync_every: Duration::from_secs(1), convert: true, compress: true } }
}

/// The state while recording.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecorderStatus {
    /// Events written to a log.
    pub saved: u64,
    /// Events that did not fit in the recorder's queue or memory.
    pub lost: u64,
    /// Events in memory because writing fails at the moment.
    pub waiting: u64,
    pub write_errors: u64,
    /// The latest write error. Recording works again when `waiting` is zero.
    pub last_error: Option<String>,
}

#[derive(Debug)]
pub struct Recording {
    /// One per UTC day, or more after a restart or write error. Their contents
    /// are never deleted or overwritten.
    pub logs: Vec<PathBuf>,
    pub status: RecorderStatus,
    /// Where each converted log went. A failed conversion leaves its log as it
    /// is. Logs left by an earlier crash are converted too.
    pub parquet: Vec<(PathBuf, Result<Report>)>,
    /// Logs that could not be compressed. They are still there.
    pub compress_errors: Vec<(PathBuf, anyhow::Error)>,
}

pub struct Recorder { thread: JoinHandle<Result<Recording>>, status: Arc<Mutex<RecorderStatus>> }

impl Recorder {
    /// Get the inbox from `Hub::recorder`, so a slow disk cannot delay the
    /// feed. Logs go in `folder` and converted files in `folder/parquet`.
    pub fn start(folder: &Path, registry: &MarketRegistry, inbox: Inbox, settings: RecorderSettings) -> Result<Self> {
        for market in registry.markets() {
            check_names(market.symbols())?;
        }
        check_names(registry.markets().iter().map(|market| market.name()))?;
        std::fs::create_dir_all(folder).with_context(|| format!("Cannot create {}", folder.display()))?;
        // Held until the recording is finished.
        let lock = File::create(folder.join("recorder.lock"))?;
        match lock.try_lock() {
            Err(TryLockError::WouldBlock) => anyhow::bail!("Another recorder is using {}", folder.display()),
            other => other?,
        }
        let leftovers = if settings.convert || settings.compress { logs_in(folder)? } else { Vec::new() };
        let (folder, header) = (folder.to_owned(), header(registry));
        let status = Arc::new(Mutex::new(RecorderStatus::default()));
        let shared = status.clone();
        let thread = std::thread::Builder::new().name("live-recorder".into()).spawn(move || {
            let _lock = lock;
            record(folder, header, inbox, settings, leftovers, shared)
        })?;
        Ok(Self { thread, status })
    }

    pub fn status(&self) -> RecorderStatus { self.status.lock().expect("Recorder status").clone() }

    /// Wait for the feed to end and the last conversion to finish. Check the
    /// status in the result, as `lost` also counts events that never got saved.
    pub fn finish(self) -> Result<Recording> {
        self.thread.join().unwrap_or_else(|_| Err(anyhow::anyhow!("The recorder panicked")))
    }
}

/// Names become file names, and Windows does not tell a from A.
fn check_names(names: impl IntoIterator<Item = impl AsRef<str>>) -> Result<()> {
    let mut seen = BTreeSet::new();
    for name in names {
        let name = name.as_ref();
        ensure!(is_file_name(name), "{name:?} cannot be used as a file name");
        ensure!(seen.insert(name.to_lowercase()), "{name:?} differs from another name only in upper and lower case");
    }
    Ok(())
}

fn is_file_name(name: &str) -> bool {
    !name.is_empty() && !name.starts_with('.') && !name.ends_with(['.', ' '])
        && !name.contains(|c: char| c.is_control() || "/\\:*?\"<>|".contains(c))
}

fn header(registry: &MarketRegistry) -> Vec<u8> {
    let markets = registry.markets().iter().map(|market| json!({"name": market.name(), "symbols": market.symbols()})).collect::<Vec<_>>();
    // Event numbers continue across the logs of one session.
    let session = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |time| time.as_nanos() as u64);
    let text = json!({"session": session, "markets": markets}).to_string();
    [MAGIC.as_slice(), &(text.len() as u32).to_le_bytes(), text.as_bytes()].concat()
}

/// Logs that an earlier run did not finish with, oldest first.
fn logs_in(folder: &Path) -> Result<Vec<PathBuf>> {
    let mut logs = std::fs::read_dir(folder)?.map(|entry| Ok(entry?.path())).collect::<Result<Vec<_>>>()?;
    // Only real logs. Other files in the folder are none of our business.
    logs.retain(|path| path.extension().is_some_and(|extension| extension == "log") && LogReader::open(path).is_ok());
    logs.sort();
    Ok(logs)
}

fn compressed(log: &Path) -> PathBuf { log.with_extension("log.zst") }

struct Log { path: PathBuf, file: File, bytes: u64, events: u64, synced: Instant }

impl Log {
    fn create(folder: &Path, header: &[u8], day: i64) -> Result<Self> {
        // The first free name, so a restart on the same day starts a new log.
        for part in 1.. {
            let path = folder.join(format!("{}_{part:03}.log", date(day)));
            if compressed(&path).try_exists()? { continue; }
            match File::create_new(&path) {
                Ok(file) => {
                    let mut log = Self { path, file, bytes: header.len() as u64, events: 0, synced: Instant::now() };
                    if let Err(error) = log.file.write_all(header) {
                        log.abandon();
                        return Err(error.into());
                    }
                    return Ok(log);
                }
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error).with_context(|| format!("Cannot create {}", path.display())),
            }
        }
        unreachable!()
    }

    /// Give up a log that cannot be written. Returns whether it holds events.
    fn abandon(&mut self) -> bool {
        // Cut off a half-written part, as it will be written to the next log.
        let _ = self.file.set_len(self.bytes);
        if self.events == 0 { let _ = std::fs::remove_file(&self.path); }
        self.events > 0
    }
}

/// Days since 1970 to YYYY-MM-DD.
fn date(day: i64) -> String {
    let shifted = day + 719_468;
    let (era, of_era) = (shifted.div_euclid(146_097), shifted.rem_euclid(146_097));
    let year_of_era = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * of_year + 2) / 153;
    let month = if month_index < 10 { month_index + 3 } else { month_index - 9 };
    format!("{:04}-{month:02}-{:02}", year_of_era + era * 400 + i64::from(month <= 2), of_year - (153 * month_index + 2) / 5 + 1)
}

fn record(folder: PathBuf, header: Vec<u8>, inbox: Inbox, settings: RecorderSettings, leftovers: Vec<PathBuf>,
          status: Arc<Mutex<RecorderStatus>>) -> Result<Recording> {
    let (finished, waiting) = mpsc::channel::<PathBuf>();
    for log in leftovers { let _ = finished.send(log); }
    let output = folder.join("parquet");
    // This work is slow, so it must not hold up the recording.
    let converter = std::thread::Builder::new().name("live-converter".into()).spawn(move || {
        let (mut parquet, mut compress_errors) = (Vec::new(), Vec::new());
        for log in waiting {
            let target = output.join(log.file_stem().expect("Log name"));
            if settings.convert && !target.exists() {
                let report = std::fs::create_dir_all(&output).map_err(Into::into).and_then(|()| {
                    // Left by a crash. Only the one recorder of this folder writes here.
                    let partial = output.join(format!("{}.partial", log.file_stem().expect("Log name").to_string_lossy()));
                    if partial.exists() { std::fs::remove_dir_all(&partial)?; }
                    convert(&[&log], &target)
                });
                parquet.push((target.clone(), report));
            }
            // An unconverted log is tried again at the next start.
            if settings.compress && (!settings.convert || target.exists()) && let Err(error) = compress(&log) { compress_errors.push((log, error)); }
        }
        (parquet, compress_errors)
    })?;
    let mut writer = Writer { folder: &folder, header: &header, sync_every: settings.sync_every, finished, status: &status, log: None,
                              day: i64::MIN, waiting: Vec::new(), retry_at: None, logs: Vec::new() };
    writer.run(inbox);
    let Writer { finished, mut logs, .. } = writer;
    drop(finished);
    let (parquet, compress_errors) = converter.join().map_err(|_| anyhow::anyhow!("The converter panicked"))?;
    for log in &mut logs {
        if !log.exists() { *log = compressed(log); }
    }
    let status = status.lock().expect("Recorder status").clone();
    Ok(Recording { logs, status, parquet, compress_errors })
}

struct Writer<'a> {
    folder: &'a Path,
    header: &'a [u8],
    sync_every: Duration,
    finished: mpsc::Sender<PathBuf>,
    status: &'a Mutex<RecorderStatus>,
    log: Option<Log>,
    day: i64,
    /// Encoded events that are not in a log yet.
    waiting: Vec<u8>,
    retry_at: Option<Instant>,
    logs: Vec<PathBuf>,
}

impl Writer<'_> {
    fn run(&mut self, mut inbox: Inbox) {
        let mut last = inbox.connected_after();
        while let Ok(event) = inbox.receive() {
            let skipped = event.sequence - last - 1;
            last = event.sequence;
            // Midnight itself still belongs to the day before. The last candle
            // of a day ends then. Late events never reopen an earlier day.
            let day = event.time_ns.saturating_sub(1).div_euclid(DAY_NS).max(self.day);
            if day != self.day {
                self.write();
                self.close();
                self.day = day;
            }
            let full = self.waiting.len() >= WAITING_BYTES;
            if !full { self.waiting.extend_from_slice(&event.encode()); }
            if skipped > 0 || full { self.status.lock().expect("Recorder status").lost += skipped + u64::from(full); }
            // Hand over to the system whenever there is a moment to spare.
            if self.waiting.len() >= WRITE_BYTES || inbox.is_empty() { self.write(); }
        }
        self.status.lock().expect("Recorder status").lost += inbox.last_offered() - last;
        // The disk may recover, but do not wait for it forever.
        for _ in 0..3 {
            if let Some(at) = self.retry_at { std::thread::sleep(at.saturating_duration_since(Instant::now())); }
            self.write();
            if self.waiting.is_empty() { break; }
        }
        self.close();
        let mut status = self.status.lock().expect("Recorder status");
        status.lost += (self.waiting.len() / BYTES) as u64;
        status.waiting = 0;
    }

    /// Write what is waiting. After an error, continue in a new log.
    fn write(&mut self) {
        if self.waiting.is_empty() || self.retry_at.is_some_and(|at| Instant::now() < at) { return; }
        let result = self.try_write();
        let mut status = self.status.lock().expect("Recorder status");
        match result {
            Ok(()) => {
                status.saved += (self.waiting.len() / BYTES) as u64;
                status.waiting = 0;
                self.waiting.clear();
                self.waiting.shrink_to(WRITE_BYTES * 2);
                self.retry_at = None;
            }
            Err(error) => {
                status.write_errors += 1;
                status.last_error = Some(format!("{error:#}"));
                status.waiting = (self.waiting.len() / BYTES) as u64;
                drop(status);
                self.retry_at = Some(Instant::now() + RETRY);
                if let Some(mut log) = self.log.take() && log.abandon() { self.hand_over(log.path); }
            }
        }
    }

    fn try_write(&mut self) -> Result<()> {
        let log = match &mut self.log {
            Some(log) => log,
            empty => empty.insert(Log::create(self.folder, self.header, self.day)?),
        };
        // Before the write, so that an error leaves nothing written twice.
        if log.synced.elapsed() >= self.sync_every {
            log.file.sync_data()?;
            log.synced = Instant::now();
        }
        log.file.write_all(&self.waiting)?;
        log.bytes += self.waiting.len() as u64;
        log.events += (self.waiting.len() / BYTES) as u64;
        Ok(())
    }

    fn close(&mut self) {
        let Some(log) = self.log.take() else { return };
        if let Err(error) = log.file.sync_data() {
            let mut status = self.status.lock().expect("Recorder status");
            status.write_errors += 1;
            status.last_error = Some(error.to_string());
        }
        self.hand_over(log.path);
    }

    fn hand_over(&mut self, log: PathBuf) {
        self.logs.push(log.clone());
        let _ = self.finished.send(log);
    }
}

/// Replace a finished log with a smaller copy that holds the same bytes.
fn compress(log: &Path) -> Result<()> {
    let target = compressed(log);
    let partial = log.with_extension("log.zst.partial");
    let mut file = File::create(&partial)?;
    zstd::stream::copy_encode(File::open(log)?, &mut file, 3)?;
    file.sync_all()?;
    drop(file);
    let (mut original, mut copy) = (File::open(log)?, zstd::stream::read::Decoder::new(File::open(&partial)?)?);
    let (mut a, mut b) = (vec![0; 1 << 20], vec![0; 1 << 20]);
    loop {
        let count = original.read(&mut a)?;
        if count == 0 { break; }
        copy.read_exact(&mut b[..count])?;
        ensure!(a[..count] == b[..count], "The compressed copy of {} is different", log.display());
    }
    ensure!(copy.read(&mut b)? == 0, "The compressed copy of {} is longer", log.display());
    drop(copy);
    std::fs::rename(&partial, &target)?;
    drop(original);
    Ok(std::fs::remove_file(log)?)
}

/// Reads a log, compressed or not, up to its end, or up to the point where a crash cut it off.
pub(crate) struct LogReader {
    file: Box<dyn BufRead>,
    /// Logs of one recorder share it.
    pub session: u64,
    /// Market names and their symbols, in the order of the instrument numbers.
    pub markets: Vec<(String, Vec<String>)>,
    /// Bytes after the last complete event.
    pub ignored_bytes: u64,
}

impl LogReader {
    pub fn open(path: &Path) -> Result<Self> {
        let mut raw = BufReader::with_capacity(1 << 16, File::open(path).with_context(|| format!("Cannot open {}", path.display()))?);
        // The first bytes of every zstd file.
        let mut file: Box<dyn BufRead> = if raw.fill_buf()?.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            Box::new(BufReader::with_capacity(1 << 16, zstd::stream::read::Decoder::with_buffer(raw)?))
        } else { Box::new(raw) };
        let read = (|| -> Result<_> {
            let mut start = [0; 12];
            file.read_exact(&mut start)?;
            ensure!(&start[..8] == MAGIC, "Not a live data log");
            let mut names = Vec::new();
            let length = u64::from(u32::from_le_bytes(start[8..].try_into()?));
            ensure!((&mut file).take(length).read_to_end(&mut names)? as u64 == length, "Incomplete header");
            let text = serde_json::from_slice::<Value>(&names)?;
            let session = text["session"].as_u64().context("Missing session")?;
            let markets = text["markets"].as_array().context("Missing markets")?.iter().map(|market| {
                let name = market["name"].as_str().context("Missing market name")?.to_owned();
                let symbols = market["symbols"].as_array().context("Missing symbols")?.iter()
                    .map(|symbol| Ok(symbol.as_str().context("Invalid symbol")?.to_owned())).collect::<Result<Vec<_>>>()?;
                Ok((name, symbols))
            }).collect::<Result<Vec<_>>>()?;
            Ok((session, markets))
        })();
        let (session, markets) = read.with_context(|| format!("Cannot read {}", path.display()))?;
        ensure!(markets.iter().all(|(name, symbols)| is_file_name(name) && symbols.iter().all(|symbol| is_file_name(symbol))), "Invalid instrument name");
        Ok(Self { file, session, markets, ignored_bytes: 0 })
    }

    pub fn next(&mut self) -> Result<Option<LiveEvent>> {
        let mut bytes = [0; BYTES];
        let mut filled = 0;
        while filled < BYTES {
            match self.file.read(&mut bytes[filled..]) {
                Ok(0) => break,
                Ok(count) => filled += count,
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Err(error.into()),
            }
        }
        if filled == BYTES && let Some(event) = LiveEvent::decode(&bytes) { return Ok(Some(event)); }
        // Nothing after damaged bytes can be trusted.
        self.ignored_bytes += filled as u64 + std::io::copy(&mut self.file, &mut std::io::sink())?;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn writer<'a>(folder: &'a Path, header: &'a [u8], status: &'a Mutex<RecorderStatus>, finished: mpsc::Sender<PathBuf>) -> Writer<'a> {
        Writer { folder, header, sync_every: Duration::ZERO, finished, status, log: None, day: 20_812, waiting: Vec::new(), retry_at: None, logs: Vec::new() }
    }

    #[test]
    fn failed_writes_are_retried_in_a_new_log_without_loss_or_repeats() {
        let base = std::env::temp_dir().join(format!("live-writer-{}", std::process::id()));
        std::fs::create_dir(&base).unwrap();
        let folder = base.join("logs");
        let registry = MarketRegistry::new(vec![backtest_engine::market::MarketDefinition::new("T", vec!["A".into()]).unwrap()]).unwrap();
        let (header, status) = (header(&registry), Mutex::new(RecorderStatus::default()));
        let (finished, _logs) = mpsc::channel();
        let mut writer = writer(&folder, &header, &status, finished);
        let mut sequence = 0;
        let mut add = |writer: &mut Writer<'_>| {
            sequence += 1;
            let event = LiveEvent::trade(backtest_engine::market::InstrumentId::new(0, 0), 1000 * sequence as i64, 5, 1, None);
            writer.waiting.extend_from_slice(&LiveEvent { sequence, ..event }.encode());
            writer.write();
        };
        let state = || { let status = status.lock().unwrap(); (status.saved, status.waiting, status.write_errors, status.lost) };

        // The folder does not exist yet. It is not tried again at once.
        add(&mut writer);
        add(&mut writer);
        assert_eq!(state(), (0, 1, 1, 0));
        std::fs::create_dir(&folder).unwrap();
        writer.retry_at = Some(Instant::now());
        add(&mut writer);
        assert_eq!(state(), (3, 0, 1, 0));

        // A disk that suddenly refuses writes. The file is now read-only.
        let log = writer.log.as_mut().unwrap();
        log.file = File::open(&log.path).unwrap();
        add(&mut writer);
        assert_eq!((state(), writer.logs.len()), ((3, 1, 2, 0), 1));
        assert!(status.lock().unwrap().last_error.is_some());
        writer.retry_at = Some(Instant::now());
        add(&mut writer);
        writer.close();
        assert_eq!((state(), writer.logs.len()), ((5, 0, 2, 0), 2));
        let report = convert(&writer.logs, &base.join("out")).unwrap();
        assert_eq!((report.ticks, report.lost_events, report.ignored_bytes), (5, 0, 0));

        // Compression keeps every byte, and its name is not used again.
        let original = std::fs::read(&writer.logs[1]).unwrap();
        compress(&writer.logs[1]).unwrap();
        assert!(!writer.logs[1].exists());
        assert_eq!(zstd::decode_all(File::open(compressed(&writer.logs[1])).unwrap()).unwrap(), original);
        assert_eq!(Log::create(&folder, &header, 20_812).unwrap().path.file_name().unwrap(), "2026-12-25_003.log");
        // An empty log is not left behind.
        let mut empty = Log::create(&folder, &header, 20_812).unwrap();
        assert!(!empty.abandon() && !empty.path.exists());
        // An event that was only partly written is cut off.
        let mut torn = Log::create(&folder, &header, 20_812).unwrap();
        torn.file.write_all(&[1; BYTES * 3 / 2]).unwrap();
        (torn.bytes, torn.events) = (torn.bytes + BYTES as u64, 1);
        assert!(torn.abandon());
        assert_eq!(std::fs::metadata(&torn.path).unwrap().len(), torn.bytes);
        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn dates_match_the_calendar() {
        for (day, expected) in [(0, "1970-01-01"), (-1, "1969-12-31"), (59, "1970-03-01"), (11_016, "2000-02-29"),
                                (20_812, "2026-12-25"), (20_819, "2027-01-01"), (47_540, "2100-02-28"), (47_541, "2100-03-01")] {
            assert_eq!(date(day), expected);
        }
    }

    #[test]
    fn unsafe_names_are_refused() {
        assert!(check_names(["AB", "aB"]).is_err() && check_names(["AB", "AC"]).is_ok());
        for name in ["", "..", "a/b", "a\\b", "C:x", "x.", "a\n"] { assert!(!is_file_name(name), "{name:?}"); }
        for name in ["BTCUSDT", "M&M", "BRK.B", "NIFTY 50"] { assert!(is_file_name(name), "{name:?}"); }
    }
}
