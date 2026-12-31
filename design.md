# System Architecture & Technical Design (`hdfs_fast_dl`)

## 1. Overview & Design Goals
`hdfs_fast_dl` is a native Python extension module built in Rust (`cdylib`) designed to overcome the latency, GIL contention, and dependency overhead of pure-Python WebHDFS clients (`requests`, `hdfs`) and JVM-based tools (`hdfs dfs -get`) on Kerberized Hadoop clusters.

### Key Architectural Decisions
1. **Cross-Compilation Compatibility (`macOS -> Linux x86_64`):**
   - **TLS:** Uses `reqwest` with `rustls-tls` (`default-features = false`) instead of `native-tls` to eliminate OpenSSL header/ABI mismatches across Linux distributions.
   - **Kerberos (GSS-API):** Avoids linking against `libkrb5-dev` C headers at compile time. Instead, uses `libloading` to dynamically open `libgssapi_krb5.so.2` (or `.so`) on the target Linux host and invokes `gss_import_name` + `gss_init_sec_context` using the standard RFC 2744 `GSS_C_NT_HOSTBASED_SERVICE` OID (`1.2.840.113554.1.2.1.4` -> `[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x01, 0x04]`).
2. **Corporate Network Resilience:**
   - Explicitly configures `reqwest::Client` with `.no_proxy()` to bypass system HTTP proxy environment variables (`HTTP_PROXY`/`HTTPS_PROXY`) when reaching internal DataNode hostnames.
   - Uses `HDFS_FAST_DL_CA_BUNDLE` to trust enterprise certificates. The legacy setting accepts invalid certificates if this variable is unset.
   - Disables automatic HTTP redirects (`Policy::none()`) because WebHDFS returns a `307 Temporary Redirect` from NameNode to DataNode, requiring custom header handling between hops.
3. **Concurrency Model & GIL Management:**
   - All Python entrypoints release the Python GIL via `py.allow_threads(|| ...)` and spin up a multi-threaded `tokio::runtime::Builder::new_multi_thread()`.
   - Global `tokio::sync::Semaphore` bounds total concurrent HTTP connections (`concurrency`) across all files and chunks to prevent overwhelming NameNodes or DataNodes.
   - CPU-heavy compression and line-splitting run inside `tokio::task::spawn_blocking` so Tokio's async I/O threads remain unblocked.

---

## 2. Data Flow Pipelines

### A. WebHDFS Authentication Flow
1. Request to NameNode (`GET` or `PUT` on `/webhdfs/v1/...`) includes `Authorization: Negotiate <base64_spnego_token>` generated for `HTTP@<host>`.
2. NameNode validates the SPNEGO token against the user's active Kerberos credential cache (`KRB5CCNAME`) and responds with `307 Temporary Redirect` + `Location: <datanode_url_with_delegation_token>`.
3. Subsequent data transfer (`GET` chunk or `PUT` stream) goes directly to `<datanode_url>` without re-sending SPNEGO headers (authenticated via the embedded HDFS delegation token).
4. **Note on `user.name`:** Omitted from URLs because Kerberized clusters derive the principal directly from the SPNEGO ticket and reject `user.name` query spoofing.

### B. Parallel Chunked Download (`download_single_file_to_temp`)
1. Queries `?op=GETFILESTATUS` to retrieve exact `FileStatus.length`.
2. Pre-allocates a raw file in a unique directory beside the output (`file.set_len(total_size)`).
3. Divides `[0, total_size)` into chunks of `chunk_size_mb * 1024 * 1024` bytes.
4. Spawns async tasks in a `JoinSet`, each acquiring a permit from the shared `Semaphore`.
5. Each task fetches `?op=OPEN&offset=<offset>&length=<len>`, follows the `307` redirect to the DataNode, and verifies HTTP 200 and the exact byte count before writing at `SeekFrom::Start(offset)` behind a `tokio::sync::Mutex<File>`.

### C. Archiving & Row-Splitting Pipelines
- **Standard Zip (`run_standard_pipeline`):**
  - After all downloads complete, `spawn_blocking` streams each staged file via a 1 MiB `BufReader` into a `ZipWriter` (`SimpleFileOptions` with `Deflated` or `Stored` + optional `AesMode::Aes256`).
  - Both pipelines flush the staged ZIP and rename it into place. A temporary directory guard removes staging files on return or error.
- **Row-Split Zip (`run_row_split_pipeline`):**
  - Wraps the staged file reader in `flate2::read::MultiGzDecoder` if the source filename ends with `.gz`/`.gzip` (supports multi-member Gzip streams produced by Spark/Hadoop), otherwise reads raw bytes.
  - Uses `BufRead::read_until(b'\n', &mut line_buf)` to stream line-by-line with memory proportional to the longest physical line plus the header.
  - Captures the first line as `header_bytes` when `has_header=true` and writes it at the start of every new `<stem>_partNNN.<ext>` entry inside the shared `ZipWriter`.

### D. Streaming Upload (`run_upload_pipeline`)
1. Iterates over `(local_path, hdfs_dest_path)` pairs bounded by `Semaphore(concurrency)`.
2. Sends `PUT /webhdfs/v1/<hdfs_dest_path>?op=CREATE&overwrite=<bool>` with SPNEGO header to obtain the `307` DataNode `Location`.
3. Wraps `tokio::fs::File` in a 1 MiB chunked async stream (`futures_util::stream::unfold` -> `reqwest::Body::wrap_stream`) and `PUT`s directly to the DataNode (`201 Created`).

### E. Jupyter Notebook Progress Reporting
- Standard terminal progress crates (`indicatif`) suppress output or spam newlines in Jupyter `ipykernel` non-TTY environments.
- Instead, background monitor tasks poll `AtomicU64` byte/row counters and acquire the GIL briefly (`Python::with_gil`) to call `builtins.print(msg, flush=True)`, guaranteeing real-time line-by-line output in both Jupyter Notebooks and standard terminals.

---

### F. Multipart API uploads

`src/api/uploader.rs` uses the local file length and `read_exact` for each sequential POST. Empty files return their destination without any POST. A bounded stream schedules different files concurrently. The receiver must support the append semantics described in [the README](readme.md).

## 3. Code layout

- `src/lib.rs` registers the Python module. `src/bindings/` validates Python arguments and releases the GIL.
- `src/core/` contains GSS-API, HTTP client setup and progress output.
- `src/hdfs/` handles WebHDFS, while `src/api/` handles bearer-authenticated multipart uploads.
- `src/pipelines/download.rs` shares metadata lookup, scheduling and temporary storage between the two ZIP paths.
- `src/archive/` contains ZIP options, archive finalization and physical-line splitting.

Keep the runtime loading of GSS-API and the proxy policy for the internal cluster. Test native dependencies with the Linux Zig build before introducing them.
