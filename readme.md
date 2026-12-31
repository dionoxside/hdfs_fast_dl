# hdfs_fast_dl

Python extension built with Rust, PyO3 and Tokio. Download files from WebHDFS, create a ZIP, then upload it to WebHDFS with Kerberos or to a multipart HTTP API with a bearer token.

The deployment target is CPython 3.7 on Linux x86_64. The pinned PyO3 version supports CPython 3.7 through 3.12. Build a wheel for the exact interpreter and platform you use.

## Features

- **Zero-JVM & Zero-Hadoop CLI Dependency:** Communicates directly with WebHDFS REST API (`http` / `https`).
- **Dynamic Kerberos (SPNEGO):** Loads system `libgssapi_krb5.so.2` at runtime via `libloading` (uses active `kinit` ticket).
- **Parallel Chunked Download:** Splits large HDFS files into byte-range chunks (`offset` & `length`) downloaded concurrently across Tokio worker threads.
- **Auto Gzip Decompression & Row Splitting:** Streams `.gz` / `.gzip` or plain text files line-by-line with memory proportional to the longest line and header. It can repeat a header in every part and use AES-256 when requested.
- **Jupyter-Friendly Live Progress:** Streams real-time progress bars directly to Python's `sys.stdout` (`builtins.print(..., flush=True)`).
- **Cross-Compiled Wheel (`manylinux_2_17_x86_64`):** Built on macOS using `maturin` + `zig` targeting Python 3.7 on Linux without needing local Kerberos/OpenSSL C headers.

---

## Build & Installation

### 1. Build Wheel (on macOS targeting Linux x86_64 / Python 3.7)
```bash
maturin build --locked --release --zig --compatibility manylinux_2_17 --target x86_64-unknown-linux-gnu -i python3.7
```
Copy the CPython 3.7 wheel from `target/wheels/` to the target server. The filename can include both manylinux2014 and manylinux_2_17 tags.

### 2. Install on Target Linux Server / Jupyter
```bash
python3.7 -m pip install --force-reinstall ./hdfs_fast_dl-*-cp37-cp37m-*x86_64.whl
```
*(In Jupyter Notebook, always run **Kernel -> Restart** after reinstalling the `.whl` so the updated `.so` binary is loaded.)*

### 3. Prerequisite on Target Linux
The four WebHDFS functions require a valid Kerberos ticket. The multipart API only needs its bearer token.
```bash
kinit -kt /path/to/user.keytab username@EXAMPLE.COM
```

---

## TLS and ZIP settings

Set the trusted CA bundle **before** sending credentials. Both WebHDFS and the API use this setting.

```bash
export HDFS_FAST_DL_CA_BUNDLE=/path/to/company-ca.pem
```

**Compatibility warning** — Without this variable the extension accepts invalid TLS certificates, as in the original internal deployment. With a PEM bundle it verifies certificates using the configured roots and built-in roots. An unreadable or empty bundle fails the request.

For AES-256, pass both `password` and `encryption="aes"`. A password alone retains the legacy ZipCrypto format. Omit both options for a plain ZIP. Unsupported encryption names raise `ValueError`.

The download pipelines stage all source files and a new ZIP beside the output. Allow enough disk space for both. The destination is replaced only after the ZIP has been finalized and flushed. Concurrent successful calls targeting the same output can still replace each other's results.

## Python API Reference & Usage

### 1. `list_files` — Recursive HDFS Directory & File Discovery
Scans an HDFS directory (and optionally all subdirectories) via `?op=LISTSTATUS`. The original keyword `suffix_filter` is also supported. Use only one spelling per call.

```python
import os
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
    password=os.environ["ZIP_PASSWORD"],
    encryption="aes",
    use_https=True,
    show_progress=True,
)
```

### 3. `download_and_split_rows` — Download, Decompress `.gz`, Split by Row & Zip
This function counts physical lines. Quoted CSV fields that span multiple lines require a CSV parser before splitting. Empty inputs and header-only inputs with `has_header=True` produce zero parts. The older keyword `inner_name` is also supported. Use only one spelling per call.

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
    password=os.environ["ZIP_PASSWORD"],
    encryption="aes",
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

### 5. `upload_files_api` — Multipart POST to an HTTP API

```python
import os
import hdfs_fast_dl

uploaded = hdfs_fast_dl.upload_files_api(
    files=[("combined_output.zip", "/incoming/combined_output.zip")],
    url_upload=os.environ["UPLOAD_URL"],
    token=os.environ["UPLOAD_TOKEN"],  # Supply the token without the Bearer prefix
    site_url=os.environ["SITE_URL"],
    chunk_size_mb=4,
    max_concurrency=4,
)
```

Each tuple contains the local path and the server's `file_path` field. The client sends `Authorization: Bearer …` and three multipart fields on every request. The `file` field includes the original filename, bytes and MIME type. The other fields are `file_path` and `site_url`.

- Chunks of one file are sent in order. Different files may upload concurrently. The result lists the destinations in input order.
- Sizes use MiB (1,048,576 bytes). Empty files are intentionally skipped without a POST. Their destinations are still included in the result. For a nonempty file up to 4 MiB the default sends one POST. A file of 4 MiB plus 17 bytes generates two POSTs. Use positive sizes and concurrency values.
- The server must append successive chunks for the same destination. **Confirm this contract before uploading large files.** The existing protocol has no upload ID, offset or final marker. A server that replaces the destination on each POST can return success while keeping only the last chunk.
- Use the final API URL. A redirect or non-2xx response fails the operation. Earlier accepted chunks can remain on the server. Check remote state before retrying.
- For a staging test, download the result independently and compare its size and SHA-256 with the local ZIP. A successful status alone does not verify the assembled file.

## Local tests

Use the interpreter that matches the installed wheel.

```bash
cargo fmt --check
PYO3_PYTHON="$(command -v python3.7)" cargo test --locked
python3.7 -m unittest discover -s tests -v
```

Tests use temporary files and loopback HTTP servers. Live Kerberos and the remote API require separate integration checks.
