# hdfs_fast_dl

Python extension built with Rust, PyO3 and Tokio. Download files from WebHDFS, create a ZIP, then upload it to WebHDFS with Kerberos or to a multipart HTTP API with a bearer token.

The deployment target is CPython 3.7 on Linux x86_64. The pinned PyO3 version supports CPython 3.7 through 3.12. Build a wheel for the exact interpreter and platform you use.

## Features

- **Zero-JVM & Zero-Hadoop CLI Dependency:** Communicates directly with WebHDFS REST API (`http` / `https`).
- **Dynamic Kerberos (SPNEGO):** Loads system `libgssapi_krb5.so.2` at runtime via `libloading` (uses active `kinit` ticket).
- **Parallel Chunked Download:** Splits large HDFS files into byte-range chunks (`offset` & `length`) downloaded concurrently within the resource budget.
- **Auto Gzip Decompression & Row Splitting:** Streams `.gz` / `.gzip` or plain text files line-by-line with memory proportional to the longest line and header. It can repeat a header in every part and supports legacy ZipCrypto and AES-128/192/256.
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

The default disk pipelines stage all source files and a new ZIP beside the output. Allow enough disk space for both. The opt-in streaming mode stages only the ZIP. The destination is replaced only after the ZIP has been finalized and flushed. Concurrent successful calls targeting the same output can still replace each other's results.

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

## Low-resource Podman / Cloudera profile (0.2.0)

The following example targets a **0.5 vCPU, 1.5 GB RAM** container. It is a conservative starting point, not a performance guarantee. Existing positional arguments remain valid; new options are keyword-only.

```python
import hdfs_fast_dl as hdfs

print(hdfs.resource_snapshot())  # missing cgroup / RSS values are None

hdfs.download_and_zip(
    host="namenode.corp.local",
    port=9871,
    hdfs_paths=["/user/data/report.csv"],
    output_zip_path="report.zip",
    chunk_size_mb=4,
    concurrency=2,
    compression_level=1,
    zip_mode="streaming",         # opt-in; "disk" remains default
    memory_budget_mb=32,
    adaptive=True,
    download_retries=3,           # initial attempt + up to 3 retries
    encryption=hdfs.Encryption.NONE,
    log_json=True,
    show_progress=False,
)
```

### Resource controls

- `memory_budget_mb=64` (1–256 MiB): hard reservation limit for managed HDFS range and API multipart payload buffers per operation; a shared 256 MiB reservation limit across calls in the same process. This is **not a total RAM/RSS limit**. Python, Tokio, TLS/HTTP buffers, filesystem page cache, Gzip/ZIP buffers, file metadata, allocator overhead and other processes consume additional memory. HDFS upload reserves a nominal 1 MiB per active file; HTTP and Tokio may hold additional buffers. A very large list of files or ZIP entries still costs metadata memory.
- `adaptive=True`: checks Linux cgroup v1/v2 memory and CPU limits (including visible ancestors) roughly every second. Working-set estimate is usage minus inactive file cache; it is an estimate, not available RAM. Quota at or below 1 CPU caps admission to two concurrent chunks/files. At 80% working/limit pressure, halve admission concurrency and soft byte window; at 90%, reduce to one chunk and a quarter of the configured budget. If cumulative cgroup throttled time increases by at least 20% of the sampling interval, reduce admission to one; this is a heuristic (can exceed 100% for aggregated threads), not CPU utilization. Recover gradually after three samples below 70% memory pressure and low throttling (below 5% or unavailable). In-flight leases finish naturally; one otherwise-idle chunk can exceed the soft window, never the hard reservation limit. If metrics are absent, fall back to static limits. Adaptive control does not reclaim memory from other applications or guarantee against OOM.
- `chunk_size_mb`: for HDFS downloads the requested range size is clamped to the configured hard budget; API multipart size is never changed automatically. If the API chunk exceeds the budget, the call fails validation before POST.
- `resource_snapshot()`: dictionary of cgroup `memory_limit_bytes`, `memory_current_bytes`, `memory_working_estimate_bytes`, `cpu_quota`, cumulative `cpu_usage_us`, `cpu_throttled_us`, and process `process_rss_bytes`. Values may be None when unavailable; CPU counters can be from the limiting visible cgroup, not just this process. Calculate CPU cores consumed from delta usage / delta wall time in microseconds. The cgroup selected for memory reporting is the most pressured visible finite ancestor.
- `log_json=True`: JSON lines to process stderr; events include operation start/finish, periodic resource samples, adaptive adjustments, HDFS retries, typed failures and published ZIP. `operation_id` identifies a call within a process. No token, password, URL, delegation token, response body, or HDFS path is intentionally written to structured logs. `show_progress` is independent. Start at 32–64 MiB with concurrency 2 and measure; more concurrency may worsen throughput at 0.5 vCPU.
- Runtime and HTTP connection pools are reused per Python process. Runtime uses one Tokio worker and up to eight lazily created blocking worker threads for I/O/auth/compression; at most one ZIP compression job per process. CPU quota still governs all threads. The extension rejects use in a forked child if the parent initialized the runtime; import/initialize in the child before use or use a spawn-based worker. Do not fork an active ETL.

### ZIP modes

| Mode | Temporary disk | Download/ZIP processing | Trade-off |
|---|---|---|---|
| `disk` (default) | complete raw files + staged ZIP | parallel bounded range GETs; compression after download | higher disk use; can be faster on high-latency HDFS |
| `streaming` | staged ZIP only | one validated range at a time, then ZIP writer consumes it before the next range | less disk and payload RAM; no overlap/prefetch, potentially slower on high-latency HDFS |

Both use a staged seekable ZIP file because the ZIP writer needs to finalize headers and central directory; neither streams unfinished ZIP bytes into the external API. Previous destination remains intact until final rename. Streaming works with regular files and the line-based Gzip/CSV split path. In row splitting, the header and any individual physical line are capped at min(8 MiB, half the configured memory budget); exceeding it raises ResourceError instead of allocating an unbounded buffer. Multiline CSV fields are still not supported. Hybrid disk spill is not implemented.

Encryption accepts either a string or the Python string enum `Encryption.NONE`, `ZIPCRYPTO` (alias `ZCRYPTO`), `AES128`, `AES192`, `AES256` (`AES` alias). String forms include "none", "zipcrypto", "zcrypto", "aes128", "aes192", "aes256", "aes". A password alone defaults to ZipCrypto for compatibility. Explicit NONE with a password, encryption without password, and empty password are rejected. ZipCrypto is weak legacy encryption, not a security recommendation; AES ZIP requires compatible extraction software. Unsupported algorithms are not silently substituted.

### Retry, error handling and cancellation

Only WebHDFS download metadata/range GETs are retried (timeouts/network failures, short range bodies, HTTP 429/500/502/503/504), with exponential backoff and bounded jitter. A range contributes to progress only after validation and successful write/receipt; retries do not append duplicate bytes. Permanent HTTP failures (e.g. 403/404), authentication failures and unexpected oversized responses fail immediately. Source paths should refer to immutable completed data; size checks are not end-to-end source checksums. No automatic retries or resume for multipart POST or WebHDFS CREATE, because remote partial state/idempotency is not guaranteed.

```python
import threading
import hdfs_fast_dl as hdfs

token = hdfs.CancellationToken()
# A different thread could call token.cancel() to stop this operation.
try:
    hdfs.download_and_zip("namenode.corp.local", 9871, ["/data/file.csv"],
                          "report.zip", cancel_token=token, zip_mode="streaming")
except hdfs.CancelledError:
    print("Cancelled; unpublished staged files removed.")
except hdfs.HttpError as exc:
    print("HTTP failure:", exc)
except hdfs.HdfsFastDlError as exc:
    print("ETL failed:", exc)
```

`CancellationToken` is one-shot, thread safe and optional on all public operations. A pre-cancelled token fails before work (empty API inputs remain a no-op). Ctrl+C on the Python main thread triggers cooperative cancellation and waits for cleanup, then propagates KeyboardInterrupt. ZIP cancellation is checked at each read/row/before publish; blocking system I/O, GSS calls and ZIP finalization cannot always be interrupted instantly. Once final rename completes, publication is committed. Remote uploads may have already written data; cancellation does not roll them back. SIGKILL/OOM cannot guarantee cleanup.

Public error subclasses of `HdfsFastDlError` (itself a RuntimeError) include `NetworkError`, `HttpError`, `IntegrityError`, `ArchiveError`, `AuthenticationError`, `ResourceError`, `CancelledError`, and `LocalIoError`. Old `except RuntimeError` code still works. Argument validation uses ValueError (and Python's own TypeError/OverflowError for invalid argument types).

### Integration tests

```bash
# Installed CPython 3.7 extension / wheel
python3.7 -m unittest discover -s tests -p test_python.py -v
PYTHON=python3.7 bash tests/run_webhdfs.sh
```

The WebHDFS script builds an isolated test-only GSS library into a temporary directory and uses it exclusively for localhost tests; never set its library path for real HDFS. It exercises the unchanged production binary without using a real credential. The cgroup tests use synthetic v1/v2 fixtures. Real resource measurements, Kerberos, and external API reassembly must still be validated on the target Podman container.

To compare modes on the actual resource-limited pod, run this twice with the same immutable input and a new output path each time, replacing the host/path with yours:

```bash
python3.7 examples/benchmark_zip.py --host namenode.corp.local --port 9871 --path /data/report.csv --output bench-disk.zip --mode disk
python3.7 examples/benchmark_zip.py --host namenode.corp.local --port 9871 --path /data/report.csv --output bench-stream.zip --mode streaming
```

Compare duration, peak process RSS, average process CPU cores, output size and each ZIP entry SHA-256. Inspect cgroup JSON samples and Podman stats for total container usage. Repeat on representative files, with identical compression and other ETL workloads, before choosing the default; these results are not a substitute for real HDFS/API validation.
