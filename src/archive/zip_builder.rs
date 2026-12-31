use std::{
    fs::File as StdFile,
    io::{BufReader, BufWriter, Read, Write},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use zip::unstable::write::FileOptionsExt;
use zip::{
    write::{FileOptions, SimpleFileOptions},
    AesMode, CompressionMethod, ZipWriter,
};

pub(crate) fn build_zip_options<'a>(
    compression_level: i64,
    password: Option<&'a str>,
    encryption: Option<&str>,
) -> FileOptions<'a, ()> {
    let method = if compression_level == 0 {
        CompressionMethod::Stored
    } else {
        CompressionMethod::Deflated
    };

    let mut options: FileOptions<'a, ()> = SimpleFileOptions::default()
        .compression_method(method)
        .compression_level(if compression_level == 0 {
            None
        } else {
            Some(compression_level)
        })
        .large_file(true);

    if let Some(pwd) = password {
        let is_aes = encryption
            .map(|e| e.eq_ignore_ascii_case("aes"))
            .unwrap_or(false);
        if is_aes {
            options = options.with_aes_encryption(AesMode::Aes256, pwd);
        } else {
            options = options.with_deprecated_encryption(pwd.as_bytes());
        }
    }

    options
}

pub(crate) fn create_zip_archive(
    entries: Vec<(String, String)>,
    output_path: String,
    compression_level: i64,
    password: Option<String>,
    encryption: Option<String>,
    compressed_counter: Arc<AtomicU64>,
) -> Result<(), String> {
    let output_file = StdFile::create(&output_path).map_err(|e| e.to_string())?;
    let writer = BufWriter::with_capacity(1024 * 1024, output_file);
    let mut zip = ZipWriter::new(writer);
    let options = build_zip_options(
        compression_level,
        password.as_deref(),
        encryption.as_deref(),
    );

    let mut buf = vec![0u8; 1024 * 1024];
    for (raw_path, inner_filename) in entries {
        let input_file = StdFile::open(&raw_path).map_err(|e| e.to_string())?;
        let mut reader = BufReader::with_capacity(1024 * 1024, input_file);
        zip.start_file(&inner_filename, options)
            .map_err(|e| e.to_string())?;
        loop {
            let n = Read::read(&mut reader, &mut buf).map_err(|e| e.to_string())?;
            if n == 0 {
                break;
            }
            Write::write_all(&mut zip, &buf[..n]).map_err(|e| e.to_string())?;
            compressed_counter.fetch_add(n as u64, Ordering::Relaxed);
        }
    }
    zip.finish().map_err(|e| e.to_string())?;
    Ok(())
}
