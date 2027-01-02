"""Run each mode in a fresh CPython process inside the target container.
Uses the user's existing Kerberos ticket and HDFS TLS configuration.
Writes the requested ZIP; does not upload or delete remote data.
"""
import argparse
import hashlib
import json
import os
import resource
import time
import zipfile
import hdfs_fast_dl as hdfs

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", required=True, type=int)
    parser.add_argument("--path", action="append", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--mode", choices=["disk", "streaming"], required=True)
    parser.add_argument("--chunk", type=int, default=4)
    parser.add_argument("--budget", type=int, default=32)
    parser.add_argument("--concurrency", type=int, default=2)
    parser.add_argument("--level", type=int, default=1)
    parser.add_argument("--http", action="store_true")
    args = parser.parse_args()
    if os.path.exists(args.output):
        parser.error("Choose a new output path for benchmarking")
    before = hdfs.resource_snapshot()
    start = time.perf_counter()
    cpu = time.process_time()
    n = hdfs.download_and_zip(args.host, args.port, args.path, args.output,
          zip_mode=args.mode, use_https=not args.http, show_progress=False,
          chunk_size_mb=args.chunk, concurrency=args.concurrency,
          memory_budget_mb=args.budget, compression_level=args.level, log_json=True)
    elapsed = time.perf_counter() - start
    cpu_elapsed = time.process_time() - cpu
    peak_rss_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    after = hdfs.resource_snapshot()
    # Verify ZIP entries, not merely HTTP status. Time excludes this validation.
    with zipfile.ZipFile(args.output) as z:
        bad = z.testzip()
        if bad is not None:
            raise RuntimeError("ZIP CRC check failed")
        entries = []
        for info in z.infolist():
            digest = hashlib.sha256()
            with z.open(info) as f:
                while True:
                    data = f.read(1024 * 1024)
                    if not data:
                        break
                    digest.update(data)
            entries.append({"name": info.filename, "size": info.file_size, "sha256": digest.hexdigest()})
    print(json.dumps({
        "mode": args.mode, "duration_seconds": elapsed,
        "process_cpu_seconds": cpu_elapsed, "mean_process_cpu_cores": cpu_elapsed / max(elapsed, 1e-9),
        "peak_process_rss_kib_linux": peak_rss_kib, "source_bytes": n,
        "zip_bytes": os.path.getsize(args.output), "throughput_mib_s": n / 1048576 / max(elapsed, 1e-9),
        "before": before, "after": after, "zip_entries": entries,
    }, indent=2))

if __name__ == "__main__":
    main()
