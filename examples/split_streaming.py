"""Split immutable HDFS CSV/GZ input into a local ZIP; no remote writes."""
import argparse
import hdfs_fast_dl as hdfs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', required=True)
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--path', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--rows', type=int, default=500000)
    parser.add_argument('--mode', choices=['disk', 'streaming'], default='streaming')
    parser.add_argument('--no-header', action='store_true')
    args = parser.parse_args()
    print(hdfs.resource_snapshot())
    parts = hdfs.download_and_split_rows(
        args.host, args.port, [args.path], args.output,
        rows_per_file=args.rows, has_header=not args.no_header,
        zip_mode=args.mode, chunk_size_mb=4, concurrency=2,
        memory_budget_mb=32, adaptive=True, compression_level=1,
        download_retries=3, log_json=True, show_progress=False,
        encryption=hdfs.Encryption.NONE,
    )
    print('ZIP parts:', parts)


if __name__ == '__main__':
    main()
