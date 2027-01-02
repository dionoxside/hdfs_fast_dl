use crate::core::{
    error::{Error, Kind, Result},
    resources::Operation,
};
use std::{
    fs::File,
    io::{BufWriter, Read, Seek, Write},
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use zip::{
    unstable::write::FileOptionsExt,
    write::{FileOptions, SimpleFileOptions},
    AesMode, CompressionMethod, ZipWriter,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Encryption {
    None,
    ZipCrypto,
    Aes128,
    Aes192,
    Aes256,
}
pub(crate) struct ArchiveOptions {
    compression_level: i64,
    password: Option<String>,
    encryption: Encryption,
}
impl ArchiveOptions {
    pub fn new(
        compression_level: i64,
        password: Option<String>,
        encryption: Option<String>,
    ) -> std::result::Result<Self, String> {
        if !(0..=9).contains(&compression_level) {
            return Err("compression_level must be between 0 and 9".into());
        }
        let encryption =
            match encryption
                .as_deref()
                .map(str::to_ascii_lowercase)
                .as_deref()
            {
                None if password.is_some() => Encryption::ZipCrypto,
                None => Encryption::None,
                Some("none") => Encryption::None,
                Some("zipcrypto" | "zcrypto" | "standard") => Encryption::ZipCrypto,
                Some("aes128" | "aes-128" | "aes_128") => Encryption::Aes128,
                Some("aes192" | "aes-192" | "aes_192") => Encryption::Aes192,
                Some("aes" | "aes256" | "aes-256" | "aes_256") => Encryption::Aes256,
                _ => return Err(
                    "encryption must be none, zipcrypto, aes128, aes192 or aes256 (aes = aes256)"
                        .into(),
                ),
            };
        if encryption == Encryption::None && password.is_some() {
            return Err("encryption='none' cannot be used with a password".into());
        }
        if encryption != Encryption::None && password.as_deref().map_or(true, str::is_empty) {
            return Err("Encryption requires a non-empty password".into());
        }
        Ok(Self {
            compression_level,
            password,
            encryption,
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
        match (self.encryption, self.password.as_deref()) {
            (Encryption::ZipCrypto, Some(p)) => options.with_deprecated_encryption(p.as_bytes()),
            (Encryption::Aes128, Some(p)) => options.with_aes_encryption(AesMode::Aes128, p),
            (Encryption::Aes192, Some(p)) => options.with_aes_encryption(AesMode::Aes192, p),
            (Encryption::Aes256, Some(p)) => options.with_aes_encryption(AesMode::Aes256, p),
            _ => options,
        }
    }
}
pub(crate) fn write_archive<T>(
    directory: &Path,
    output: &str,
    op: &Operation,
    write_entries: impl FnOnce(&mut ZipWriter<BufWriter<File>>) -> Result<T>,
) -> Result<T> {
    op.check()?;
    let staged = directory.join("archive.zip");
    let file = File::create(&staged)?;
    let mut zip = ZipWriter::new(BufWriter::with_capacity(256 * 1024, file));
    let result = write_entries(&mut zip)?;
    op.check()?;
    let mut writer = zip.finish()?;
    writer.flush()?;
    drop(writer);
    op.check()?;
    std::fs::rename(&staged, output)
        .map_err(|e| Error::new(Kind::Io, format!("Cannot publish archive: {}", e)))?;
    Ok(result)
}
pub(crate) fn write_reader<W: Write + Seek>(
    zip: &mut ZipWriter<W>,
    mut input: impl Read,
    name: &str,
    archive: &ArchiveOptions,
    counter: &Arc<AtomicU64>,
    op: &Operation,
) -> Result<()> {
    zip.start_file(name, archive.file_options())?;
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        op.check()?;
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        zip.write_all(&buf[..n])?;
        counter.fetch_add(n as u64, Ordering::Relaxed);
    }
    Ok(())
}
