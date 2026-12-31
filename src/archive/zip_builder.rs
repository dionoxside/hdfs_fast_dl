use std::{
    fs::File as StdFile,
    io::{BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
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

pub(crate) struct ArchiveOptions {
    compression_level: i64,
    password: Option<String>,
    aes: bool,
}

impl ArchiveOptions {
    pub fn new(
        compression_level: i64,
        password: Option<String>,
        encryption: Option<String>,
    ) -> Result<Self, String> {
        if !(0..=9).contains(&compression_level) {
            return Err("compression_level must be between 0 and 9".into());
        }
        if password.as_deref() == Some("") || (encryption.is_some() && password.is_none()) {
            return Err("Encryption requires a non-empty password".into());
        }
        // Preserve the password-only format used by existing callers.
        let aes = match encryption.as_deref() {
            None => false,
            Some(mode) if mode.eq_ignore_ascii_case("aes") => true,
            Some(mode) if mode.eq_ignore_ascii_case("zipcrypto") => false,
            Some(_) => return Err("encryption must be 'aes' or 'zipcrypto'".into()),
        };
        Ok(Self {
            compression_level,
            password,
            aes,
        })
    }

    pub fn file_options(&self) -> FileOptions<'_, ()> {
        let options = SimpleFileOptions::default().large_file(true);
        let options = if self.compression_level == 0 {
            options.compression_method(CompressionMethod::Stored)
        } else {
            options
                .compression_method(CompressionMethod::Deflated)
                .compression_level(Some(self.compression_level))
        };
        match self.password.as_deref() {
            Some(pwd) if self.aes => options.with_aes_encryption(AesMode::Aes256, pwd),
            Some(pwd) => options.with_deprecated_encryption(pwd.as_bytes()),
            None => options,
        }
    }
}

/// Keep an existing output intact until both the ZIP footer and buffered writes succeed.
pub(crate) fn write_archive<T>(
    directory: &Path,
    output: &str,
    write_entries: impl FnOnce(&mut ZipWriter<BufWriter<StdFile>>) -> Result<T, String>,
) -> Result<T, String> {
    let staged = directory.join("archive.zip");
    let file = StdFile::create(&staged).map_err(|e| e.to_string())?;
    let mut zip = ZipWriter::new(BufWriter::with_capacity(1024 * 1024, file));
    let result = write_entries(&mut zip)?;
    let mut writer = zip.finish().map_err(|e| e.to_string())?;
    writer.flush().map_err(|e| e.to_string())?;
    drop(writer);
    std::fs::rename(&staged, output).map_err(|e| format!("Cannot publish {}: {}", output, e))?;
    Ok(result)
}

pub(crate) fn write_files<W: Write + std::io::Seek>(
    zip: &mut ZipWriter<W>,
    entries: Vec<(PathBuf, String)>,
    inner_names: &[String],
    archive: &ArchiveOptions,
    compressed_counter: Arc<AtomicU64>,
) -> Result<(), String> {
    let options = archive.file_options();
    let mut buf = vec![0u8; 1024 * 1024];
    for (idx, (raw_path, name)) in entries.into_iter().enumerate() {
        let inner_filename = inner_names
            .get(idx)
            .filter(|n| !n.trim().is_empty())
            .unwrap_or(&name);
        let input_file = StdFile::open(&raw_path).map_err(|e| e.to_string())?;
        let mut reader = BufReader::with_capacity(1024 * 1024, input_file);
        zip.start_file(inner_filename, options)
            .map_err(|e| e.to_string())?;
        loop {
            let n = Read::read(&mut reader, &mut buf).map_err(|e| e.to_string())?;
            if n == 0 {
                break;
            }
            zip.write_all(&buf[..n]).map_err(|e| e.to_string())?;
            compressed_counter.fetch_add(n as u64, Ordering::Relaxed);
        }
    }
    Ok(())
}
