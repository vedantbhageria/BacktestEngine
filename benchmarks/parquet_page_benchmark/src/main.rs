use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::column::page::{Page, PageMetadata, PageReader};
use parquet::column::reader::{ColumnReader, get_column_reader};
use parquet::errors::ParquetError;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::reader::FileReader;
use parquet::file::serialized_reader::{ReadOptionsBuilder, SerializedFileReader};
use parquet::schema::types::ColumnPath;
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use market_data::Kind;
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
use std::time::Instant;

const SIZES: [usize; 4] = [4096, 8192, 16384, 32768];
const COLUMNS: [&str; 6] = ["timestamp_offset_ms", "open", "high", "low", "close", "volume"];
const EXPECTED_FILES: usize = 400;
const EXPECTED_ROWS: usize = 13_104_000;
const EXPECTED_GROUPS: usize = 400;

/// One file per instrument and month, in a market folder or in a prepared copy of one.
fn parquet_paths(market: &Path) -> Result<Vec<PathBuf>> {
    let paths: Vec<_> = Kind::Candles.instruments(market)?.into_values().flatten().collect();
    ensure!(paths.len() == EXPECTED_FILES, "Expected {EXPECTED_FILES} source files, found {}", paths.len());
    Ok(paths)
}

fn prepare(source: &Path, directory: &Path, size: usize) -> Result<()> {
    ensure!(!directory.exists(), "Output already exists: {}", directory.display());
    fs::create_dir_all(directory)?;
    for path in parquet_paths(source)? {
        let input = ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?)?;
        let schema = input.schema().clone();
        ensure!(schema.fields().iter().map(|field| field.name().as_str()).eq(COLUMNS), "Unexpected source schema");
        let groups: Vec<usize> = input.metadata().row_groups().iter().map(|group| group.num_rows() as usize).collect();
        let key_values = schema.metadata().iter().map(|(key, value)| KeyValue::new(key.clone(), Some(value.clone()))).collect();
        let mut properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(1)?))
            .set_dictionary_enabled(false)
            .set_encoding(Encoding::PLAIN)
            .set_data_page_row_count_limit(size)
            .set_data_page_size_limit(1024 * 1024)
            .set_write_batch_size(1024)
            .set_max_row_group_row_count(None)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_offset_index_disabled(false)
            .set_key_value_metadata(Some(key_values));
        for column in &COLUMNS[..5] {
            properties = properties.set_column_encoding(ColumnPath::from(*column), Encoding::DELTA_BINARY_PACKED);
        }
        let output = directory.join(path.strip_prefix(source)?);
        fs::create_dir_all(output.parent().context("Missing folder")?)?;
        let mut writer = ArrowWriter::try_new(File::create(&output)?, schema, Some(properties.build()))?;
        for (index, rows) in groups.into_iter().enumerate() {
            let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?)?
                .with_row_groups(vec![index])
                .with_batch_size(rows)
                .build()?;
            let batch = reader.next().context("Missing source row group")??;
            ensure!(batch.num_rows() == rows && reader.next().is_none(), "Source row group did not decode as one batch");
            writer.write(&batch)?;
            writer.flush()?;
        }
        writer.close()?;
    }
    println!("Prepared {EXPECTED_FILES} Parquet files, page limit {size}");
    Ok(())
}

struct FileInput {
    reader: SerializedFileReader<Bytes>,
    bases: Vec<i64>,
    interval: i64,
}

fn metadata_value<'a>(reader: &'a SerializedFileReader<Bytes>, name: &str) -> Result<&'a str> {
    reader.metadata().file_metadata().key_value_metadata()
        .and_then(|values| values.iter().find(|value| value.key == name))
        .and_then(|value| value.value.as_deref())
        .with_context(|| format!("Missing footer metadata: {name}"))
}

fn load_compressed(directory: &Path) -> Result<(Vec<FileInput>, usize)> {
    let mut files = Vec::new();
    let mut bytes = 0;
    for path in parquet_paths(directory)? {
        let data = Bytes::from(fs::read(&path)?);
        bytes += data.len();
        let options = ReadOptionsBuilder::new().with_page_index().build();
        let reader = SerializedFileReader::new_with_options(data, options)?;
        let bases: Vec<i64> = serde_json::from_str(metadata_value(&reader, "row_group_bases_ms")?)?;
        let interval: i64 = metadata_value(&reader, "bar_interval_ms")?.parse()?;
        ensure!(bases.len() == reader.num_row_groups() && interval == 60_000, "Incorrect time metadata");
        files.push(FileInput { reader, bases, interval });
    }
    Ok((files, bytes))
}

#[derive(Clone, Copy)]
struct BlockHeader {
    base_timestamp_ms: i64,
    first_row: usize,
    rows: usize,
    interval_ms: i64,
}

fn page_blocks(input: &FileInput, row_group: usize, page_size: usize) -> Result<Vec<BlockHeader>> {
    let metadata = input.reader.metadata();
    let group = metadata.row_group(row_group);
    ensure!(group.num_columns() == COLUMNS.len(), "Unexpected number of columns");
    let index = metadata.page_index_for_row_group(row_group);
    let first = index.page_locations(0).context("Missing first column offset index")?;
    let rows = group.num_rows() as usize;
    ensure!(first.len() == rows.div_ceil(page_size), "Page count does not match configured limit");
    for column in 1..COLUMNS.len() {
        let other = index.page_locations(column).context("Missing column offset index")?;
        ensure!(other.len() == first.len(), "Page counts differ across columns");
        for (a, b) in first.iter().zip(other) {
            ensure!(a.first_row_index == b.first_row_index, "Unaligned pages across columns");
        }
    }
    let mut blocks = Vec::new();
    for (i, page) in first.iter().enumerate() {
        let start = usize::try_from(page.first_row_index)?;
        let end = match first.get(i + 1) {
            Some(next) => usize::try_from(next.first_row_index)?,
            None => rows,
        };
        ensure!(start == i * page_size && end == (start + page_size).min(rows), "Unexpected native page row count");
        blocks.push(BlockHeader { base_timestamp_ms: input.bases[row_group] + start as i64 * input.interval,
                                  first_row: start, rows: end - start, interval_ms: input.interval });
    }
    Ok(blocks)
}

#[derive(Default)]
struct Decompression {
    blocks: usize,
    rows: usize,
    groups: usize,
    physical_pages: usize,
    encoded_bytes: usize,
    max_block_encoded_bytes: usize,
}

fn decompress(input: &[FileInput], size: usize) -> Result<Decompression> {
    let mut count = Decompression::default();
    for file in input {
        for row_group in 0..file.reader.num_row_groups() {
            count.groups += 1;
            let blocks = page_blocks(file, row_group, size)?;
            let group = file.reader.get_row_group(row_group)?;
            let mut readers = (0..COLUMNS.len()).map(|column| group.get_column_page_reader(column)).collect::<parquet::errors::Result<Vec<_>>>()?;
            for header in blocks {
                let mut bytes = 0;
                for reader in &mut readers {
                    // One call returns one physically decompressed column page.
                    let page = reader.get_next_page()?.context("Missing physical page")?;
                    ensure!(page.is_data_page() && page.num_values() as usize == header.rows, "Decompressed page differs from block");
                    bytes += black_box(page.buffer().len());
                    count.physical_pages += 1;
                }
                count.blocks += 1;
                count.rows += header.rows;
                count.encoded_bytes += bytes;
                count.max_block_encoded_bytes = count.max_block_encoded_bytes.max(bytes);
            }
            for reader in &mut readers {
                ensure!(reader.get_next_page()?.is_none(), "Extra physical page after final block");
            }
        }
    }
    Ok(count)
}

#[derive(Default)]
struct PageCalls {
    pages: AtomicUsize,
    last_rows: AtomicUsize,
}

struct CountingReader {
    inner: Box<dyn PageReader>,
    calls: Arc<PageCalls>,
}

impl Iterator for CountingReader {
    type Item = parquet::errors::Result<Page>;
    fn next(&mut self) -> Option<Self::Item> { self.get_next_page().transpose() }
}

impl PageReader for CountingReader {
    fn get_next_page(&mut self) -> parquet::errors::Result<Option<Page>> {
        let result = self.inner.get_next_page()?;
        if let Some(page) = &result {
            if !page.is_data_page() {
                return Err(ParquetError::General("Unexpected non-data page".to_string()));
            }
            self.calls.pages.fetch_add(1, Ordering::Relaxed);
            self.calls.last_rows.store(page.num_values() as usize, Ordering::Relaxed);
        }
        Ok(result)
    }
    fn peek_next_page(&mut self) -> parquet::errors::Result<Option<PageMetadata>> { self.inner.peek_next_page() }
    fn skip_next_page(&mut self) -> parquet::errors::Result<()> {
        Err(ParquetError::General("Unexpected page skip in full scan".to_string()))
    }
    fn at_record_boundary(&mut self) -> parquet::errors::Result<bool> { self.inner.at_record_boundary() }
}

struct Block {
    header: BlockHeader,
    candles: [Vec<i64>; 5],
}

fn verify_calls(calls: &PageCalls, expected_pages: usize, rows: usize) -> Result<()> {
    ensure!(calls.pages.load(Ordering::Relaxed) == expected_pages && calls.last_rows.load(Ordering::Relaxed) == rows,
            "Decoder did not decompress exactly one matching page for the block");
    Ok(())
}

fn decode_blocks(input: &[FileInput], size: usize) -> Result<Vec<Vec<Block>>> {
    let mut symbols = Vec::new();
    for file in input {
        let mut output = Vec::new();
        for row_group in 0..file.reader.num_row_groups() {
            let blocks = page_blocks(file, row_group, size)?;
            let group = file.reader.get_row_group(row_group)?;
            let schema = group.metadata().schema_descr();
            let mut readers = Vec::new();
            let mut observations = Vec::new();
            for column in 0..COLUMNS.len() {
                let calls = Arc::new(PageCalls::default());
                let page_reader = CountingReader { inner: group.get_column_page_reader(column)?, calls: calls.clone() };
                readers.push(get_column_reader(schema.column(column), Box::new(page_reader)));
                observations.push(calls);
            }
            let mut offsets = Vec::<i32>::with_capacity(size);
            for (block_index, header) in blocks.into_iter().enumerate() {
                offsets.clear();
                let ColumnReader::Int32ColumnReader(reader) = &mut readers[0] else { bail!("Expected INT32 offsets") };
                let result = reader.read_records(header.rows, None, None, &mut offsets)?;
                ensure!(result == (header.rows, header.rows, header.rows), "Timestamp decode row mismatch");
                verify_calls(&observations[0], block_index + 1, header.rows)?;
                for (i, &offset) in offsets.iter().enumerate() {
                    let expected = (header.first_row + i) as i64 * header.interval_ms;
                    ensure!((offset as u32) as i64 == expected, "Non-regular or misaligned timestamp");
                }
                ensure!(header.base_timestamp_ms == file.bases[row_group] + header.first_row as i64 * header.interval_ms, "Incorrect block base time");
                let mut candles: [Vec<i64>; 5] = std::array::from_fn(|_| Vec::with_capacity(header.rows));
                for column in 1..COLUMNS.len() {
                    let ColumnReader::Int64ColumnReader(reader) = &mut readers[column] else { bail!("Expected INT64 OHLCV") };
                    let result = reader.read_records(header.rows, None, None, &mut candles[column - 1])?;
                    ensure!(result == (header.rows, header.rows, header.rows), "Candle decode row mismatch");
                    verify_calls(&observations[column], block_index + 1, header.rows)?;
                }
                output.push(Block { header, candles });
            }
            // No extra decoded pages or records may remain in any column.
            let mut scratch32 = Vec::new();
            let mut scratch64 = Vec::new();
            for reader in &mut readers {
                let result = match reader {
                    ColumnReader::Int32ColumnReader(reader) => reader.read_records(1, None, None, &mut scratch32)?,
                    ColumnReader::Int64ColumnReader(reader) => reader.read_records(1, None, None, &mut scratch64)?,
                    _ => bail!("Unexpected column type"),
                };
                ensure!(result == (0, 0, 0), "Extra decoded data after final block");
            }
        }
        symbols.push(output);
    }
    Ok(symbols)
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct SignalResult {
    rows: usize,
    crosses: u64,
    volume: u128,
    price_checksum: i128,
    timestamp_checksum: i128,
}

fn execute(symbols: &[Vec<Block>]) -> SignalResult {
    let mut result = SignalResult { rows: 0, crosses: 0, volume: 0, price_checksum: 0, timestamp_checksum: 0 };
    for symbol in symbols {
        let initial = symbol[0].candles[3][0] as f64;
        let (mut fast, mut slow, mut above) = (initial, initial, false);
        for block in symbol {
            let [open, high, low, close, volume] = &block.candles;
            for i in 0..block.header.rows {
                let price = close[i] as f64;
                fast += (price - fast) * (2.0 / 21.0);
                slow += (price - slow) * (2.0 / 51.0);
                let cross = fast > slow;
                result.crosses += u64::from(cross && !above);
                above = cross;
                result.volume += (volume[i] as u64) as u128;
                result.price_checksum += open[i] as i128 + high[i] as i128 + low[i] as i128 + close[i] as i128;
                result.timestamp_checksum += (block.header.base_timestamp_ms + i as i64 * block.header.interval_ms) as i128;
            }
            result.rows += block.header.rows;
        }
    }
    black_box(result)
}

fn proc_memory() -> Result<(usize, usize)> {
    let status = fs::read_to_string("/proc/self/status")?;
    let get = |field: &str| -> Result<usize> {
        let line = status.lines().find(|line| line.starts_with(field)).with_context(|| format!("Missing {field}"))?;
        Ok(line.split_whitespace().nth(1).context("Missing RAM value")?.parse::<usize>()? * 1024)
    };
    Ok((get("VmRSS:")?, get("VmHWM:")?))
}

#[derive(Debug, Serialize, Deserialize)]
struct Run {
    page_size: usize,
    blocks: usize,
    groups: usize,
    physical_pages: usize,
    disk_bytes: usize,
    decompressed_encoded_bytes: usize,
    decompression_seconds: f64,
    decode_seconds: f64,
    execute_seconds: f64,
    rss_before_decode: usize,
    rss_after_decode: usize,
    peak_rss: usize,
    decoded_column_bytes: usize,
    max_block_encoded_bytes: usize,
    max_block_decoded_bytes: usize,
    result: SignalResult,
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

fn worker(directory: &Path, size: usize) -> Result<()> {
    let (files, disk_bytes) = load_compressed(directory)?;
    let started = Instant::now();
    let verification = decompress(&files, size)?;
    let decompression_seconds = started.elapsed().as_secs_f64();
    ensure!(verification.rows == EXPECTED_ROWS && verification.groups == EXPECTED_GROUPS,
            "Unexpected dataset row/group count");
    ensure!(verification.physical_pages == verification.blocks * COLUMNS.len(), "Incorrect page count");

    let (rss_before_decode, _) = proc_memory()?;
    let started = Instant::now();
    let symbols = decode_blocks(&files, size)?;
    let decode_seconds = started.elapsed().as_secs_f64();
    let (rss_after_decode, peak_rss) = proc_memory()?;
    let all_blocks = symbols.iter().flatten();
    let decoded_column_bytes = all_blocks.clone().map(|block| block.header.rows * 5 * 8).sum();
    let max_block_decoded_bytes = all_blocks.clone().map(|block| block.header.rows * (5 * 8 + 4)).max().context("No blocks")?;
    ensure!(all_blocks.count() == verification.blocks, "Decoded block count differs from decompression pass");

    let warmup = execute(&symbols);
    ensure!(warmup.rows == EXPECTED_ROWS, "Incorrect execution row count");
    let mut times = Vec::new();
    for _ in 0..5 {
        let started = Instant::now();
        let result = execute(&symbols);
        times.push(started.elapsed().as_secs_f64());
        ensure!(result == warmup, "Execution results differ between runs");
    }
    println!("{}", serde_json::to_string(&Run {
        page_size: size, blocks: verification.blocks, groups: verification.groups,
        physical_pages: verification.physical_pages, disk_bytes,
        decompressed_encoded_bytes: verification.encoded_bytes, decompression_seconds,
        decode_seconds, execute_seconds: median(times), rss_before_decode, rss_after_decode,
        peak_rss, decoded_column_bytes, max_block_encoded_bytes: verification.max_block_encoded_bytes,
        max_block_decoded_bytes, result: warmup,
    })?);
    Ok(())
}

fn run_all(source: &Path, output: &Path) -> Result<()> {
    ensure!(!output.exists(), "Collection already exists: {}", output.display());
    fs::create_dir_all(output)?;
    for size in SIZES {
        prepare(source, &output.join(size.to_string()), size)?;
    }
    benchmark_existing(output, Vec::new(), 3, "results.json")
}

fn benchmark_existing(output: &Path, mut runs: Vec<Run>, rounds: usize, report_name: &str) -> Result<()> {
    let executable = std::env::current_exe()?;
    ensure!(runs.len() % SIZES.len() == 0, "Incomplete previous benchmark rounds");
    let start_round = runs.len() / SIZES.len();
    for round in start_round..start_round + rounds {
        for position in 0..SIZES.len() {
            let size = SIZES[(position + round) % SIZES.len()];
            let completed = Command::new(&executable).arg("worker").arg(output.join(size.to_string())).arg(size.to_string()).output()?;
            ensure!(completed.status.success(), "Worker failed: {}", String::from_utf8_lossy(&completed.stderr));
            let run: Run = serde_json::from_slice(&completed.stdout)?;
            if let Some(previous) = runs.first() {
                ensure!(run.result == previous.result, "Execution output differs across page configurations");
            }
            println!("Round {} | {:5} rows/page | {} blocks | decompress {:.3}s | decode {:.3}s | execute {:.3}s | RSS increase {:.1} MB",
                     round + 1, size, run.blocks, run.decompression_seconds, run.decode_seconds, run.execute_seconds,
                     (run.rss_after_decode as f64 - run.rss_before_decode as f64) / 1e6);
            runs.push(run);
        }
    }
    let report = output.join(report_name);
    fs::write(&report, serde_json::to_string_pretty(&runs)?)?;
    println!("Verified every column page and all 13,104,000 executions for each variant. Report: {}", report.display());
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.as_slice() {
        [_, mode, directory, size] if mode == "worker" => worker(Path::new(directory), size.parse()?),
        [_, mode, source, output] if mode == "all" => run_all(Path::new(source), Path::new(output)),
        [_, mode, output, rounds] if mode == "repeat" => {
            let output = Path::new(output);
            let previous = serde_json::from_slice(&fs::read(output.join("results.json"))?)?;
            benchmark_existing(output, previous, rounds.parse()?, "results_extended.json")
        }
        _ => bail!("Usage: parquet_page_benchmark all SOURCE_DIR OUTPUT_DIR | repeat OUTPUT_DIR ROUNDS"),
    }
}
