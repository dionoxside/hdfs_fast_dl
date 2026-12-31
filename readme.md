# hdfs_fast_dl

High-performance Python extension written in Rust (`PyO3` + `Tokio`) for parallel WebHDFS file listing, chunked downloading, row-splitting, AES-256 ZIP archiving, and streaming uploads with Kerberos (SPNEGO) authentication.

## Features

- **Zero-JVM & Zero-Hadoop CLI Dependency:** Communicates directly with WebHDFS REST API (`http` / `https`).
- **Dynamic Kerberos (SPNEGO):** Loads system `libgssapi_krb5.so.2` at runtime via `libloading` (uses active `kinit` ticket).
- **Parallel Chunked Download:** Splits large HDFS files into byte-range chunks (`offset` & `length`) downloaded concurrently across Tokio worker threads.
- **Auto Gzip Decompression & Row Splitting:** Streams `.gz` / `.gzip` or plain text files line-by-line with constant memory usage, preserves CSV headers across split parts, and packs them into an AES-256 encrypted `.zip`.
- **Jupyter-Friendly Live Progress:** Streams real-time progress bars directly to Python's `sys.stdout` (`builtins.print(..., flush=True)`).
- **Cross-Compiled Wheel (`manylinux_2_17_x86_64`):** Built on macOS using `maturin` + `zig` targeting Python 3.7 on Linux without needing local Kerberos/OpenSSL C headers.

---

## Build & Installation

### 1. Build Wheel (on macOS targeting Linux x86_64 / Python 3.7)
```bash
maturin build --release --zig --target x86_64-unknown-linux-gnu -i python3.7
```
Output artifact: `target/wheels/hdfs_fast_dl-0.1.0-cp37-cp37m-manylinux_2_17_x86_64.whl`

### 2. Install on Target Linux Server / Jupyter
```bash
pip install --force-reinstall hdfs_fast_dl-0.1.0-cp37-cp37m-manylinux_2_17_x86_64.whl
```
*(In Jupyter Notebook, always run **Kernel -> Restart** after reinstalling the `.whl` so the updated `.so` binary is loaded.)*

### 3. Prerequisite on Target Linux
Ensure an active Kerberos ticket exists before calling any function:
```bash
kinit -kt /path/to/user.keytab username@https://realm.com
```

---

## Python API Reference & Usage

### 1. `list_files` — Recursive HDFS Directory & File Discovery
Scans an HDFS directory (and optionally all subdirectories) via `?op=LISTSTATUS`.

```python
import hdfs_fast_dl

files = hdfs_fast_dl.list_files(
    host="namenode.corp.local",
    port=9871,
    hdfs_dir="/user/213/2",
    suffix_filters=[".csv", ".csv.gz"],  # Optional list of extensions (None = all files)
    recursive=True,                      # Traverse all subdirectories
    use_https=True,
)
# Returns: List[Tuple[full_path: str, file_name: str, size_bytes: int]]
```

### 2. `download_and_zip` — Parallel Download & Pack into Single `.zip`
Downloads one or multiple HDFS files concurrently per chunk and writes them into a single `.zip` archive.

```python
total_bytes = hdfs_fast_dl.download_and_zip(
    host="namenode.corp.local",
    port=9871,
    hdfs_paths=["/user/data/part-00000.csv.gz", "/user/data/part-00001.csv.gz"],
    output_zip_path="combined_output.zip",
    inner_names=["jakarta.csv.gz", "bandung.csv.gz"],  # Optional custom filenames inside zip
    chunk_size_mb=16,
    concurrency=8,
    compression_level=0,        # 0 = Store (best for already-compressed .gz), 1-9 = Deflate
    password="SecretPassword",  # Optional AES-256 encryption
    use_https=True,
    show_progress=True,
)
```

### 3. `download_and_split_rows` — Download, Decompress `.gz`, Split by Row & Zip
Downloads files, transparently decompresses `.gz` streams, splits rows into `rows_per_file` chunks (preserving header row if `has_header=True`), and writes `<name>_part001.<ext>`, `<name>_part002.<ext>`, etc. into a single `.zip`.

```python
total_parts = hdfs_fast_dl.download_and_split_rows(
    host="namenode.corp.local",
    port=9871,
    hdfs_paths=["/user/data/transaksi.csv.gz"],
    output_zip_path="split_output.zip",
    rows_per_file=250_000,
    has_header=True,
    inner_names=["transaksi_q4.csv"],  # Produces transaksi_q4_part001.csv, transaksi_q4_part002.csv, ...
    chunk_size_mb=16,
    concurrency=8,
    compression_level=3,
    password="SecretPassword",
    use_https=True,
    show_progress=True,
)
```

### 4. `upload_files` — Parallel Async Streaming Upload to HDFS
Uploads multiple local files to HDFS concurrently using streaming `PUT` requests (`?op=CREATE`).

```python
uploaded_bytes = hdfs_fast_dl.upload_files(
    host="namenode.corp.local",
    port=9871,
    file_pairs=[
        ("combined_output.zip", "/user/backup/combined_output.zip"),
        ("split_output.zip", "/user/backup/split_output.zip"),
    ],
    overwrite=True,
    concurrency=4,
    use_https=True,
    show_progress=True,
)
```
# hdfs_fast_dl
# hdfs_fast_dl
