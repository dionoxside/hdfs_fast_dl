use super::zip_builder::ArchiveOptions;
use crate::core::{
    error::{Error, Kind, Result},
    resources::Operation,
};
use flate2::read::MultiGzDecoder;
use std::{
    io::{BufRead, BufReader, Read, Seek, Write},
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use zip::ZipWriter;

pub(crate) struct RowSplit {
    pub rows_per_file: usize,
    pub has_header: bool,
}

pub(crate) fn write_split_rows_to_zip<W: Write + Seek>(
    zip: &mut ZipWriter<W>,
    input: impl Read,
    source_filename: &str,
    custom_name: Option<&str>,
    split: &RowSplit,
    archive: &ArchiveOptions,
    rows_counter: &Arc<AtomicU64>,
    op: &Operation,
) -> Result<usize> {
    let source = Path::new(source_filename);
    let is_gz = source
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("gz") || ext.eq_ignore_ascii_case("gzip"));
    let clean_path = if is_gz {
        Path::new(source.file_stem().unwrap_or_default())
    } else {
        source
    };

    let default_stem = clean_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("output");
    let default_ext = clean_path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("");

    let (base_stem, inner_ext) = match custom_name.map(|n| n.trim()).filter(|n| !n.is_empty()) {
        Some(custom) => {
            let cp = Path::new(custom);
            let stem = cp.file_stem().and_then(|s| s.to_str()).unwrap_or(custom);
            let ext = cp
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or(default_ext);
            (stem, ext)
        }
        None => (default_stem, default_ext),
    };

    let options = archive.file_options();

    let raw_reader = BufReader::with_capacity(64 * 1024, input);
    let boxed_read: Box<dyn Read + '_> = if is_gz {
        Box::new(MultiGzDecoder::new(raw_reader))
    } else {
        Box::new(raw_reader)
    };

    let mut line_reader = BufReader::with_capacity(64 * 1024, boxed_read);
    let mut header_bytes: Option<Vec<u8>> = None;
    let mut line_buf = Vec::with_capacity(8192);

    if split.has_header {
        let n = read_line_bounded(&mut line_reader, &mut line_buf, op)?;
        if n == 0 {
            return Ok(0);
        }
        header_bytes = Some(std::mem::take(&mut line_buf));
    }

    let mut part_num: usize = 0;
    let mut rows_in_current_part: usize = 0;

    loop {
        line_buf.clear();
        let n = read_line_bounded(&mut line_reader, &mut line_buf, op)?;
        if n == 0 {
            break;
        }

        if part_num == 0 || rows_in_current_part >= split.rows_per_file {
            part_num += 1;
            let inner_filename = if inner_ext.is_empty() {
                format!("{}_part{:03}", base_stem, part_num)
            } else {
                format!("{}_part{:03}.{}", base_stem, part_num, inner_ext)
            };
            zip.start_file(&inner_filename, options)?;
            if let Some(ref hdr) = header_bytes {
                zip.write_all(hdr)?;
            }
            rows_in_current_part = 0;
        }

        zip.write_all(&line_buf)?;
        rows_in_current_part += 1;
        rows_counter.fetch_add(1, Ordering::Relaxed);
    }

    Ok(part_num)
}

// A malformed or exceptionally long physical line must not grow without bound.
// Header and data line each use at most min(8 MiB, 1/2 configured chunk budget).
fn read_line_bounded(
    reader: &mut impl BufRead,
    out: &mut Vec<u8>,
    op: &Operation,
) -> Result<usize> {
    let limit = (op.budget / 2).min(8 * 1024 * 1024);
    loop {
        op.check()?;
        let b = reader.fill_buf().map_err(|e| {
            let invalid = matches!(
                e.kind(),
                std::io::ErrorKind::InvalidData
                    | std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::InvalidInput
            );
            let e = Error::from(e);
            if invalid && e.kind == Kind::Io {
                Error::new(Kind::Archive, e.message)
            } else {
                e
            }
        })?;
        if b.is_empty() {
            return Ok(out.len());
        }
        let end = b.iter().position(|c| *c == b'\n').map(|n| n + 1);
        let n = end.unwrap_or(b.len());
        if n > limit - out.len() {
            return Err(Error::new(
                Kind::Resource,
                "CSV physical line exceeds limit",
            ));
        }
        out.try_reserve_exact(n)
            .map_err(|_| Error::new(Kind::Resource, "Cannot allocate line buffer"))?;
        out.extend_from_slice(&b[..n]);
        reader.consume(n);
        if end.is_some() {
            return Ok(out.len());
        }
    }
}
