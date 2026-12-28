use anyhow::{Context, Result};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

/// Writes a Parquet file whose row groups store times as offsets from a base.
pub struct Table { path: PathBuf, writer: ArrowWriter<File>, schema: Arc<Schema>, bases: Vec<i64> }

impl Table {
    /// Creates the folder too. Never replaces a file.
    pub fn create(path: PathBuf, columns: &[(&str, DataType)]) -> Result<Self> {
        let create = || { std::fs::create_dir_all(path.parent().unwrap_or(&path))?; File::create_new(&path) };
        let file = create().with_context(|| format!("Cannot create {}", path.display()))?;
        let schema = Arc::new(Schema::new(columns.iter().map(|(name, kind)| Field::new(*name, kind.clone(), false)).collect::<Vec<_>>()));
        let properties = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::try_new(1)?))
            .set_dictionary_enabled(false).set_encoding(Encoding::DELTA_BINARY_PACKED).build();
        // With Arrow's own copy of the schema, pyarrow would not show the notes.
        let options = ArrowWriterOptions::new().with_properties(properties).with_skip_arrow_metadata(true);
        Ok(Self { writer: ArrowWriter::try_new_with_options(file, schema.clone(), options)?, path, schema, bases: Vec::new() })
    }

    pub fn start_group(&mut self, base: i64) -> Result<()> {
        self.writer.flush()?;
        self.bases.push(base);
        Ok(())
    }

    pub fn end_group(&mut self) -> Result<()> { Ok(self.writer.flush()?) }
    pub fn base(&self) -> Option<i64> { self.bases.last().copied() }
    pub fn memory(&self) -> usize { self.writer.memory_size() }
    pub fn write(&mut self, columns: Vec<ArrayRef>) -> Result<()> { Ok(self.writer.write(&RecordBatch::try_new(self.schema.clone(), columns)?)?) }

    /// `bases` names the note that holds the base of each row group.
    pub fn close(mut self, bases: &str, notes: &[(&str, &str)]) -> Result<PathBuf> {
        self.writer.append_key_value_metadata(KeyValue::new(bases.to_owned(), serde_json::to_string(&self.bases)?));
        for (key, value) in notes { self.writer.append_key_value_metadata(KeyValue::new((*key).to_owned(), (*value).to_owned())); }
        self.writer.close()?;
        Ok(self.path)
    }
}
