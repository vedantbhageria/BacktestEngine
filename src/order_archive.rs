//! Private scratch file for a single replay. Each ID owns a fixed offset.
//! Never serialize Rust struct padding or platform-dependent enum layouts.
use super::*;
use std::fs::File;
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const WIDTH: usize = 104;
pub(super) enum ActiveIndex {
    Hash(std::collections::HashMap<OrderId, usize>),
    Slots(crate::active_slots::ActiveSlots<usize>),
}

impl ActiveIndex {
    #[inline]
    pub fn get(&self, id: OrderId) -> Option<usize> {
        match self {
            Self::Hash(map) => map.get(&id).copied(),
            Self::Slots(map) => map.get(OrderEngine::index(id)?).copied(),
        }
    }
    #[inline]
    pub fn set(&mut self, id: OrderId, index: usize) {
        match self {
            Self::Hash(map) => {
                map.insert(id, index);
            }
            Self::Slots(map) => map.set(OrderEngine::index(id).expect("submitted ID"), index),
        }
    }
    #[inline]
    pub fn remove(&mut self, id: OrderId) {
        match self {
            Self::Hash(map) => {
                map.remove(&id);
            }
            Self::Slots(map) => {
                map.remove(OrderEngine::index(id).expect("submitted ID"));
            }
        }
    }
}

pub(super) struct Archive {
    pub active: ActiveIndex,
    pub last: Option<OrderRecord>,
    file: Mutex<Storage>,
    // Field order closes the stream before deleting the file.
    _cleanup: Cleanup,
}
struct Stream {
    writer: BufWriter<File>,
    cursor: Option<u64>,
}
struct Cleanup(PathBuf);
impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
impl Archive {
    pub fn create(path: &Path, background: bool) -> std::io::Result<Self> {
        let path = std::path::absolute(path)?;
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        let cleanup = Cleanup(path);
        let stream = Stream {
            writer: BufWriter::with_capacity(128 * 1024, file),
            cursor: Some(0),
        };
        let storage = if background {
            Storage::Background(Background::start(stream)?)
        } else {
            Storage::Direct(stream)
        };
        Ok(Self {
            active: ActiveIndex::Hash(Default::default()),
            last: None,
            _cleanup: cleanup,
            file: Mutex::new(storage),
        })
    }
    fn offset(id: OrderId) -> Result<u64, OrderError> {
        (id.value() - 1)
            .checked_mul(WIDTH as u64)
            .ok_or(OrderError::IdExhausted)
    }
    pub fn stage(&mut self, r: OrderRecord) -> Result<(), OrderError> {
        match self.file.get_mut().unwrap() {
            Storage::Direct(stream) => stream.stage(r),
            Storage::Background(worker) => worker.stage(r),
        }
    }
    pub fn flush(&self) -> Result<(), OrderError> {
        match &mut *self.file.lock().unwrap() {
            Storage::Direct(stream) => stream.flush(),
            Storage::Background(worker) => worker.flush(),
        }
    }
    pub fn read(&self, id: OrderId) -> Result<OrderRecord, OrderError> {
        match &mut *self.file.lock().unwrap() {
            Storage::Direct(stream) => stream.read(id),
            Storage::Background(worker) => worker.read(id),
        }
    }
}

enum Storage {
    Direct(Stream),
    Background(Background),
}

impl Stream {
    fn stage(&mut self, r: OrderRecord) -> Result<(), OrderError> {
        let offset = Archive::offset(r.id)?;
        let stream = self;
        if stream.cursor.take() != Some(offset) {
            stream
                .writer
                .seek(SeekFrom::Start(offset))
                .map_err(OrderError::archive)?;
        }
        stream
            .writer
            .write_all(&encode(r))
            .map_err(OrderError::archive)?;
        stream.cursor = offset.checked_add(WIDTH as u64);
        Ok(())
    }
    fn flush(&mut self) -> Result<(), OrderError> {
        self.writer.flush().map_err(OrderError::archive)
    }
    fn read(&mut self, id: OrderId) -> Result<OrderRecord, OrderError> {
        let stream = self;
        stream.cursor = None;
        stream
            .writer
            .seek(SeekFrom::Start(Archive::offset(id)?))
            .map_err(OrderError::archive)?;
        let mut bytes = [0; WIDTH];
        stream
            .writer
            .get_mut()
            .read_exact(&mut bytes)
            .map_err(OrderError::archive)?;
        decode(id, bytes)
    }
}

fn encode(r: OrderRecord) -> [u8; WIDTH] {
    let mut b = [0; WIDTH];
    let report = r.last_report.unwrap();
    let mut pos = 0;
    macro_rules! put {
        ($v:expr) => {{
            let raw = ($v).to_le_bytes();
            b[pos..pos + raw.len()].copy_from_slice(&raw);
            pos += raw.len();
        }};
    }
    put!(r.id.value());
    put!(r.request.instrument.market);
    put!(r.request.instrument.slot);
    put!(r.request.quantity_lots);
    put!(if let OrderKind::Limit { price_ticks } = r.request.kind {
        price_ticks
    } else {
        0
    });
    put!(r.filled_lots);
    put!(r.filled_notional_ticks);
    put!(r.created_ns);
    put!(r.updated_ns);
    put!(report.sequence);
    let tag = match report.kind {
        ReportKind::Fill(f) => {
            put!(f.quantity_lots);
            put!(f.price_ticks);
            0
        }
        ReportKind::Cancelled => 1,
        ReportKind::CancelledForCash => 2,
        ReportKind::Expired => 3,
        ReportKind::Rejected(reason) => 4 + reason as u8,
        _ => unreachable!("only terminal records are archived"),
    };
    debug_assert!(pos <= 96);
    b[96] = tag;
    b[97] = u8::from(r.request.side == Side::Sell);
    b[98] = u8::from(matches!(r.request.kind, OrderKind::Limit { .. }));
    b
}
fn decode(id: OrderId, b: [u8; WIDTH]) -> Result<OrderRecord, OrderError> {
    let mut pos = 0;
    macro_rules! get {
        ($t:ty) => {{
            let start = pos;
            pos += size_of::<$t>();
            <$t>::from_le_bytes(b[start..pos].try_into().unwrap())
        }};
    }
    let invalid = OrderError::Archive(std::io::ErrorKind::InvalidData);
    if get!(u64) != id.value() || b[97] > 1 || b[98] > 1 {
        return Err(invalid);
    }
    let instrument = InstrumentId::new(get!(u32), get!(u32));
    let quantity_lots = get!(u64);
    let price_ticks = get!(i64);
    let request = OrderRequest {
        instrument,
        quantity_lots,
        side: if b[97] == 0 { Side::Buy } else { Side::Sell },
        kind: if b[98] == 0 {
            OrderKind::Market
        } else {
            OrderKind::Limit { price_ticks }
        },
    };
    let filled_lots = get!(u64);
    let filled_notional_ticks = get!(i128);
    let created_ns = get!(i64);
    let updated_ns = get!(i64);
    let sequence = get!(u64);
    use RejectionReason::*;
    let (kind, status, rejection_reason) = match b[96] {
        0 => (
            ReportKind::Fill(Fill {
                quantity_lots: get!(u64),
                price_ticks: get!(i64),
            }),
            OrderStatus::Filled,
            None,
        ),
        1 => (ReportKind::Cancelled, OrderStatus::Cancelled, None),
        2 => (
            ReportKind::CancelledForCash,
            OrderStatus::Cancelled,
            Some(InsufficientCash),
        ),
        3 => (ReportKind::Expired, OrderStatus::Expired, None),
        tag => {
            let reason = *[
                Invalid,
                Risk,
                InsufficientMargin,
                InsufficientCash,
                Venue,
                Other,
                OrderValueLimit,
                PositionValueLimit,
                DailyLossLimit,
            ]
            .get((tag - 4) as usize)
            .ok_or(invalid)?;
            (
                ReportKind::Rejected(reason),
                OrderStatus::Rejected,
                Some(reason),
            )
        }
    };
    let last_report = Some(ExecutionReport {
        order_id: id,
        sequence,
        timestamp_ns: updated_ns,
        kind,
    });
    Ok(OrderRecord {
        id,
        request,
        status,
        filled_lots,
        filled_notional_ticks,
        created_ns,
        updated_ns,
        cancel_pending: false,
        rejection_reason,
        last_report,
    })
}

use std::sync::{
    Arc, OnceLock,
    mpsc::{self, Receiver, SyncSender},
};
const ROWS: usize = 1024;
const BUFFERS: usize = 3;
type Batch = Vec<OrderRecord>;
enum Work {
    Write(Batch),
    Flush(SyncSender<Result<(), OrderError>>),
    Read(OrderId, SyncSender<Result<OrderRecord, OrderError>>),
}

// Exactly BUFFERS allocations circulate between producer, queue and writer.
// The return channel holds the entire pool, so shutdown never waits for a reader.
struct Background {
    current: Batch,
    work: Option<SyncSender<Work>>,
    free: Receiver<Batch>,
    error: Arc<OnceLock<OrderError>>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Background {
    fn start(mut stream: Stream) -> std::io::Result<Self> {
        let (tx, rx) = mpsc::sync_channel(BUFFERS);
        let (recycle, free) = mpsc::sync_channel(BUFFERS);
        for _ in 1..BUFFERS {
            recycle.send(Vec::with_capacity(ROWS)).unwrap();
        }
        let error = Arc::new(OnceLock::new());
        let failed = error.clone();
        let thread = std::thread::Builder::new()
            .name("order-archive".into())
            .spawn(move || {
                for job in rx {
                    match job {
                        Work::Write(mut batch) => {
                            for r in batch.drain(..) {
                                if let Err(e) = stream.stage(r) {
                                    let _ = failed.set(e);
                                    return;
                                }
                            }
                            if recycle.send(batch).is_err() {
                                return;
                            }
                        }
                        Work::Flush(reply) => {
                            let result = stream.flush();
                            if let Err(e) = result {
                                let _ = failed.set(e);
                            }
                            let _ = reply.send(result);
                            if result.is_err() {
                                return;
                            }
                        }
                        Work::Read(id, reply) => {
                            let result = stream.read(id);
                            if let Err(e) = result {
                                let _ = failed.set(e);
                            }
                            let _ = reply.send(result);
                            if result.is_err() {
                                return;
                            }
                        }
                    }
                }
            })?;
        Ok(Self {
            current: Vec::with_capacity(ROWS),
            work: Some(tx),
            free,
            error,
            thread: Some(thread),
        })
    }
    fn failure(&self) -> OrderError {
        *self
            .error
            .get_or_init(|| OrderError::Archive(std::io::ErrorKind::BrokenPipe))
    }
    fn send(&self, job: Work) -> Result<(), OrderError> {
        self.work
            .as_ref()
            .unwrap()
            .send(job)
            .map_err(|_| self.failure())
    }
    fn publish(&mut self) -> Result<(), OrderError> {
        if let Some(e) = self.error.get() {
            return Err(*e);
        }
        if !self.current.is_empty() {
            let batch = std::mem::take(&mut self.current);
            self.send(Work::Write(batch))?;
            self.current = self.free.recv().map_err(|_| self.failure())?;
        }
        Ok(())
    }
    fn stage(&mut self, r: OrderRecord) -> Result<(), OrderError> {
        if let Some(e) = self.error.get() {
            return Err(*e);
        }
        self.current.push(r);
        if self.current.len() == ROWS {
            self.publish()?;
        }
        Ok(())
    }
    // FIFO requests serve as barriers, including for partially filled batches.
    fn flush(&mut self) -> Result<(), OrderError> {
        self.publish()?;
        let (tx, rx) = mpsc::sync_channel(1);
        self.send(Work::Flush(tx))?;
        rx.recv().map_err(|_| self.failure())?
    }
    fn read(&mut self, id: OrderId) -> Result<OrderRecord, OrderError> {
        self.publish()?;
        let (tx, rx) = mpsc::sync_channel(1);
        self.send(Work::Read(id, tx))?;
        rx.recv().map_err(|_| self.failure())?
    }
}
impl Drop for Background {
    fn drop(&mut self) {
        let _ = self.publish();
        drop(self.work.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cancelled(id: u64) -> OrderRecord {
        let id = OrderId(id);
        OrderRecord {
            id,
            request: OrderRequest {
                instrument: InstrumentId::new(0, 0),
                side: Side::Buy,
                quantity_lots: 1,
                kind: OrderKind::Market,
            },
            status: OrderStatus::Cancelled,
            filled_lots: 0,
            filled_notional_ticks: 0,
            created_ns: 0,
            updated_ns: 1,
            cancel_pending: false,
            rejection_reason: None,
            last_report: Some(ExecutionReport {
                order_id: id,
                sequence: 1,
                timestamp_ns: 1,
                kind: ReportKind::Cancelled,
            }),
        }
    }

    #[test]
    fn exhausted_pool_waits_for_recycled_storage() {
        use std::time::Duration;
        let (tx, rx) = mpsc::sync_channel(BUFFERS);
        let (recycle, free) = mpsc::sync_channel(BUFFERS);
        for _ in 1..BUFFERS {
            recycle.send(Vec::with_capacity(ROWS)).unwrap();
        }
        // Drive the writer side manually. Hold all buffers until the last send.
        let mut producer = Background {
            current: Vec::with_capacity(ROWS),
            work: Some(tx),
            free,
            error: Arc::new(OnceLock::new()),
            thread: None,
        };
        let (done, finished) = mpsc::sync_channel(1);
        let thread = std::thread::spawn(move || {
            for id in 1..=(ROWS * BUFFERS) as u64 {
                producer.stage(cancelled(id)).unwrap();
            }
            done.send(producer.current.as_ptr() as usize).unwrap();
        });
        let mut held = vec![];
        for i in 0..BUFFERS {
            let Work::Write(batch) = rx.recv_timeout(Duration::from_secs(5)).unwrap() else {
                panic!()
            };
            assert_eq!(batch.len(), ROWS);
            assert_eq!(batch[0].id.value(), (i * ROWS + 1) as u64);
            held.push(batch);
        }
        assert_eq!(finished.try_recv(), Err(mpsc::TryRecvError::Empty));
        let mut batch = held.pop().unwrap();
        let address = batch.as_ptr() as usize;
        batch.clear();
        recycle.send(batch).unwrap();
        assert_eq!(
            finished.recv_timeout(Duration::from_secs(5)).unwrap(),
            address
        );
        thread.join().unwrap();
    }

    #[test]
    fn deferred_write_failure_is_sticky() {
        // A read-only handle makes the real OS write fail at flush.
        let path = std::env::temp_dir().join(format!(
            "bte-failure-{}-{}.bin",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        drop(File::create_new(&path).unwrap());
        let _cleanup = Cleanup(path.clone());
        let mut writer = Background::start(Stream {
            writer: BufWriter::new(File::open(path).unwrap()),
            cursor: Some(0),
        })
        .unwrap();
        writer.stage(cancelled(1)).unwrap();
        let error = writer.flush().unwrap_err();
        assert!(matches!(error, OrderError::Archive(_)));
        assert_eq!(writer.stage(cancelled(2)), Err(error));
        assert_eq!(writer.read(OrderId(1)), Err(error));
        assert_eq!(writer.flush(), Err(error));
    }

    #[test]
    fn shutdown_drains_partial_batch_and_joins_writer() {
        let path = std::env::temp_dir().join(format!(
            "bte-drain-{}-{}.bin",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let file = File::create_new(&path).unwrap();
        let _cleanup = Cleanup(path.clone());
        let mut writer = Background::start(Stream {
            writer: BufWriter::new(file),
            cursor: Some(0),
        })
        .unwrap();
        for id in 1..=ROWS as u64 + 7 {
            writer.stage(cancelled(id)).unwrap();
        }
        drop(writer);
        let bytes = std::fs::read(path).unwrap();
        assert_eq!(bytes.len(), (ROWS + 7) * WIDTH);
        for (i, chunk) in bytes.chunks_exact(WIDTH).enumerate() {
            assert_eq!(chunk, encode(cancelled(i as u64 + 1)));
        }
    }
}
