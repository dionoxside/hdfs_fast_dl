use crate::core::resources::Operation;
fn op() -> Arc<Operation> {
    Operation::new(64, false, 0, false, None, 1).unwrap()
}
use super::{
    row_splitter::{write_split_rows_to_zip, RowSplit},
    zip_builder::{write_archive, write_reader, ArchiveOptions},
};
use flate2::{write::GzEncoder, Compression};
use std::{
    fs::{self, File},
    io::{Cursor, Read, Write},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use zip::{ZipArchive, ZipWriter};

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

#[test]
fn split_multimember_gzip_with_header_and_unterminated_last_row() {
    let src = tempfile::NamedTempFile::new().unwrap();
    let mut gz = gzip(b"id,value\r\n1,one\r\n");
    gz.extend(gzip(b"2,two\r\n3,three"));
    fs::write(src.path(), gz).unwrap();
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    let counter = Arc::new(AtomicU64::new(0));
    let parts = write_split_rows_to_zip(
        &mut zip,
        File::open(src.path()).unwrap(),
        "result.csv.Gz",
        None,
        &RowSplit {
            rows_per_file: 2,
            has_header: true,
        },
        &ArchiveOptions::new(3, None, None).unwrap(),
        &counter,
        &op(),
    )
    .unwrap();
    assert_eq!(parts, 2);
    assert_eq!(counter.load(Ordering::Relaxed), 3);
    let mut result = ZipArchive::new(zip.finish().unwrap()).unwrap();
    for (name, contents) in [
        ("result_part001.csv", "id,value\r\n1,one\r\n2,two\r\n"),
        ("result_part002.csv", "id,value\r\n3,three"),
    ] {
        let mut part = String::new();
        result
            .by_name(name)
            .unwrap()
            .read_to_string(&mut part)
            .unwrap();
        assert_eq!(part, contents);
    }
}

#[test]
fn corrupt_gzip_preserves_previous_output() {
    let folder = tempfile::tempdir().unwrap();
    let output = folder.path().join("existing.zip");
    fs::write(&output, b"previous version").unwrap();
    {
        let stage = tempfile::tempdir_in(folder.path()).unwrap();
        let raw = stage.path().join("0");
        fs::write(&raw, b"invalid gzip stream").unwrap();
        let result = write_archive(stage.path(), output.to_str().unwrap(), &op(), |zip| {
            write_split_rows_to_zip(
                zip,
                File::open(&raw).unwrap(),
                "rows.gz",
                None,
                &RowSplit {
                    rows_per_file: 10,
                    has_header: false,
                },
                &ArchiveOptions::new(0, None, None).unwrap(),
                &Arc::new(AtomicU64::new(0)),
                &op(),
            )
        });
        assert!(result.is_err());
    }
    assert_eq!(fs::read(&output).unwrap(), b"previous version");
    assert_eq!(fs::read_dir(folder.path()).unwrap().count(), 1);
}

#[test]
fn write_store_and_deflate_with_custom_names_and_exact_counter() {
    let folder = tempfile::tempdir().unwrap();
    let output = folder.path().join("output.zip");
    for level in [0, 6] {
        let stage = tempfile::tempdir_in(folder.path()).unwrap();
        let raw = stage.path().join("0");
        let bytes = b"hello\x00\xff";
        fs::write(&raw, bytes).unwrap();
        let counter = Arc::new(AtomicU64::new(0));
        write_archive(stage.path(), output.to_str().unwrap(), &op(), |zip| {
            write_reader(
                zip,
                File::open(raw).unwrap(),
                "renamed.bin",
                &ArchiveOptions::new(level, None, None).unwrap(),
                &counter,
                &op(),
            )
        })
        .unwrap();
        let mut zip = ZipArchive::new(File::open(&output).unwrap()).unwrap();
        let mut actual = Vec::new();
        zip.by_name("renamed.bin")
            .unwrap()
            .read_to_end(&mut actual)
            .unwrap();
        assert_eq!(actual, bytes);
        assert_eq!(counter.load(Ordering::Relaxed), bytes.len() as u64);
    }
}

#[test]
fn explicit_aes_archive_round_trips() {
    let options = ArchiveOptions::new(6, Some("test password".into()), Some("AES".into())).unwrap();
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    zip.start_file("data", options.file_options()).unwrap();
    zip.write_all(b"example").unwrap();
    let mut result = ZipArchive::new(zip.finish().unwrap()).unwrap();
    let mut contents = Vec::new();
    let mut file = result.by_index_decrypt(0, b"test password").unwrap();
    assert!(file.encrypted());
    file.read_to_end(&mut contents).unwrap();
    assert_eq!(contents, b"example");
}

#[test]
fn all_encryption_modes_round_trip() {
    for mode in [
        "none",
        "zipcrypto",
        "zcrypto",
        "aes128",
        "aes192",
        "aes256",
        "aes",
    ] {
        let password = if mode == "none" {
            None
        } else {
            Some("password".to_string())
        };
        let opt = ArchiveOptions::new(1, password, Some(mode.into())).unwrap();
        let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
        writer.start_file("data", opt.file_options()).unwrap();
        writer.write_all(b"test payload").unwrap();
        let mut archive = ZipArchive::new(writer.finish().unwrap()).unwrap();
        let mut file = if mode == "none" {
            archive.by_index(0).unwrap()
        } else {
            archive.by_index_decrypt(0, b"password").unwrap()
        };
        let mut data = Vec::new();
        file.read_to_end(&mut data).unwrap();
        assert_eq!(data, b"test payload", "{}", mode);
    }
    assert!(ArchiveOptions::new(1, Some("password".into()), Some("none".into())).is_err());
}
