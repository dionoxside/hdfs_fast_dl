markdown
# System Architecture & Technical Design (`hdfs_fast_dl`)

## 1. Overview & Design Goals
`hdfs_fast_dl` is a native Python extension module built in Rust (`cdylib`) designed to overcome the latency, GIL contention, and dependency overhead of pure-Python WebHDFS clients (`requests`, `hdfs`) and JVM-based tools (`hdfs dfs -get`) on Kerberized Hadoop clusters.

### Key Architectural Decisions
1. **Cross-Compilation Compatibility (`macOS -> Linux x86_64`):**
   - **TLS:** Uses `reqwest` with `rustls-tls` (`default-features = false`) instead of `native-tls` to eliminate OpenSSL header/ABI mismatches across Linux distributions.
   - **Kerberos (GSS-API):** Avoids linking against `libkrb5-dev` C headers at compile time. Instead, uses `libloading` to dynamically open `libgssapi_krb5.so.2` (or `.so`) on the target Linux host and invokes `gss_import_name` + `gss_init_sec_context` using the standard RFC 2744 `GSS_C_NT_HOSTBASED_SERVICE` OID (`1.2.840.113554.1.2.1.4` -> `[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x01, 0x04]`).
2. **Corporate Network Resilience:**
   - Explicitly configures `reqwest::Client` with `.no_proxy()` to bypass system HTTP proxy environment variables (`HTTP_PROXY`/`HTTPS_PROXY`) when reaching internal DataNode hostnames.
   - Configures `.danger_accept_invalid_certs(true)` to support internal enterprise CAs / self-signed NameNode & DataNode TLS certificates.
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
2. Pre-allocates a local `.tmp` file (`file.set_len(total_size)`).
3. Divides `[0, total_size)` into chunks of `chunk_size_mb * 1024 * 1024` bytes.
4. Spawns async tasks in a `JoinSet`, each acquiring a permit from the shared `Semaphore`.
5. Each task fetches `?op=OPEN&offset=<offset>&length=<len>`, follows the `307` redirect to the DataNode, and writes bytes at `SeekFrom::Start(offset)` behind a `tokio::sync::Mutex<File>`.

### C. Archiving & Row-Splitting Pipelines
- **Standard Zip (`run_standard_pipeline`):**
  - After all `.tmp` files complete, `spawn_blocking` streams each `.tmp` file via a 1 MB `BufReader` into a `ZipWriter` (`SimpleFileOptions` with `Deflated` or `Stored` + optional `AesMode::Aes256`).
  - Temporary `.tmp` files are deleted immediately after archive finalization.
- **Row-Split Zip (`run_row_split_pipeline`):**
  - Wraps the `.tmp` file reader in `flate2::read::MultiGzDecoder` if the source filename ends with `.gz`/`.gzip` (supports multi-member Gzip streams produced by Spark/Hadoop), otherwise reads raw bytes.
  - Uses `BufRead::read_until(b'\n', &mut line_buf)` to stream line-by-line with O(1) memory footprint regardless of uncompressed file size.
  - Captures the first line as `header_bytes` when `has_header=true` and writes it at the start of every new `<stem>_partNNN.<ext>` entry inside the shared `ZipWriter`.

### D. Streaming Upload (`run_upload_pipeline`)
1. Iterates over `(local_path, hdfs_dest_path)` pairs bounded by `Semaphore(concurrency)`.
2. Sends `PUT /webhdfs/v1/<hdfs_dest_path>?op=CREATE&overwrite=<bool>` with SPNEGO header to obtain the `307` DataNode `Location`.
3. Wraps `tokio::fs::File` in a 1 MB chunked async stream (`futures_util::stream::unfold` -> `reqwest::Body::wrap_stream`) and `PUT`s directly to the DataNode (`201 Created`).

### E. Jupyter Notebook Progress Reporting
- Standard terminal progress crates (`indicatif`) suppress output or spam newlines in Jupyter `ipykernel` non-TTY environments.
- Instead, background monitor tasks poll `AtomicU64` byte/row counters and acquire the GIL briefly (`Python::with_gil`) to call `builtins.print(msg, flush=True)`, guaranteeing real-time line-by-line output in both Jupyter Notebooks and standard terminals.

---

## 3. Codebase Structure & Extension Guidelines

```text
hdfs_fast_dl/
├── Cargo.toml       # Dependencies: pyo3 0.20, tokio 1, reqwest 0.12 (rustls), zip 2.2, flate2 1.0, libloading 0.8
├── pyproject.toml   # Maturin build backend config (requires-python >= 3.7)
├── README.md        # Build instructions & Python API usage
├── DESIGN.md        # Architecture & implementation reference
└── src/
    └── lib.rs       # Complete Rust implementation (GSS-API FFI, WebHDFS async clients, ZIP/Gzip pipelines, PyO3 bindings)
```

### Rules for Future Modifications
1. **Keep Cross-Compile Pure Rust / Dynamic FFI:** Do not add crates that require native C libraries (`openssl-sys`, `gssapi-sys`, `libz-ng-sys` with native C build) unless verified with `cargo zigbuild`.
2. **Preserve `py.allow_threads`:** Any new blocking or async Python-exposed function must release the GIL before blocking on Tokio.
3. **Preserve `no_proxy()` & `danger_accept_invalid_certs(true)`:** Required for internal Hadoop cluster routing and TLS setup.
