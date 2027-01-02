# Changelog

## 0.2.0

- Typed Rust error categories and Python RuntimeError subclasses.
- Shared Tokio runtime and HTTP client pools; fork guard and one ZIP job per process.
- Managed buffer reservations, cgroup v1/v2 snapshots, adaptive admission and JSON stderr logs.
- Bounded retries for WebHDFS download metadata and range reads.
- Optional sequential streaming ZIP for standard downloads and physical-line splitting, including gzip decoding in the split path.
- Cooperative cancellation tokens and main-thread Python signal handling; staged ZIP publication and cleanup.
- Encryption enum: NONE, ZIPCRYPTO/ZCRYPTO, AES128, AES192, AES256/AES; legacy strings preserved.
- Documentation, local integration tests and benchmark example.

Compatibility: disk mode remains default; adaptive admission and download retries are now enabled by default. Upload multipart POST fields, chunk size semantics and empty-file skip behavior remain unchanged. No hybrid disk spill, CSV-aware parsing or automatic upload retry/resume. Production Kerberos, API reassembly and constrained-container performance require target-environment validation.
