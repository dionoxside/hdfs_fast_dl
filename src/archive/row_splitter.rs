use super::zip_builder::build_zip_options;
use flate2::read::MultiGzDecoder;
use std::{
    fs::File as StdFile,
    io::{BufRead, BufReader, Read, Seek, Write},
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use zip::ZipWriter;

pub(crate) fn write_split_rows_to_zip<W: Write + Seek>(
    zip: &mut ZipWriter<W>,
    raw_path: &str,
    source_filename: &str,
    custom_inner_names: Option<&str>,
    rows_per_file: usize,
    has_header: bool,
    compression_level: i64,
    password: Option<&str>,
    encryption: Option<String>,
    rows_counter: &Arc<AtomicU64>,
) -> Result<usize, String> {
    let is_gz = source_filename.to_lowercase().ends_with(".gz")
        || source_filename.to_lowercase().ends_with(".gzip");

    let clean_name = if is_gz {
        source_filename
            .strip_suffix(".gz")
            .or_else(|| source_filename.strip_suffix(".GZ"))
            .or_else(|| source_filename.strip_suffix(".gzip"))
            .or_else(|| source_filename.strip_suffix(".GZIP"))
            .unwrap_or(source_filename)
    } else {
        source_filename
    };

    let clean_path = Path::new(clean_name);
    let default_stem = clean_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("output");
    let default_ext = clean_path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("");

    let (base_stem, inner_ext) = match custom_inner_names
        .map(|n| n.trim())
        .filter(|n| !n.is_empty())
    {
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

    let options = build_zip_options(compression_level, password, encryption.as_deref());

    let input_file = StdFile::open(raw_path).map_err(|e| e.to_string())?;
    let raw_reader = BufReader::with_capacity(1024 * 1024, input_file);
    let boxed_read: Box<dyn Read> = if is_gz {
        Box::new(MultiGzDecoder::new(raw_reader))
    } else {
        Box::new(raw_reader)
    };

    let mut line_reader = BufReader::with_capacity(1024 * 1024, boxed_read);
    let mut header_bytes: Option<Vec<u8>> = None;
    let mut line_buf = Vec::with_capacity(8192);

    if has_header {
        let n = line_reader
            .read_until(b'\n', &mut line_buf)
            .map_err(|e| e.to_string())?;
        if n == 0 {
            return Ok(0);
        }
        header_bytes = Some(line_buf.clone());
        line_buf.clear();
    }

    let mut part_num: usize = 0;
    let mut rows_in_current_part: usize = 0;

    loop {
        line_buf.clear();
        let n = line_reader
            .read_until(b'\n', &mut line_buf)
            .map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }

        if part_num == 0 || rows_in_current_part >= rows_per_file {
            part_num += 1;
            let inner_filename = if inner_ext.is_empty() {
                format!("{}_part{:03}", base_stem, part_num)
            } else {
                format!("{}_part{:03}.{}", base_stem, part_num, inner_ext)
            };
            zip.start_file(&inner_filename, options)
                .map_err(|e| e.to_string())?;
            if let Some(ref hdr) = header_bytes {
                zip.write_all(hdr).map_err(|e| e.to_string())?;
            }
            rows_in_current_part = 0;
        }

        zip.write_all(&line_buf).map_err(|e| e.to_string())?;
        rows_in_current_part += 1;
        rows_counter.fetch_add(1, Ordering::Relaxed);
    }

    Ok(part_num)
}
