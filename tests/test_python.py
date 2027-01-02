"""Run against the installed extension. No live HDFS, API or credentials required."""
import io
import os
import tempfile
import threading
import unittest
import zipfile
from email.parser import BytesHeaderParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

import hdfs_fast_dl as hdfs


MIB = 1024 * 1024


class Recorder(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        boundary = b"--" + self.headers.get_boundary().encode("ascii")
        fields = {}
        for part in body.split(boundary)[1:-1]:
            header, data = part[2:-2].split(b"\r\n\r\n", 1)
            meta = BytesHeaderParser().parsebytes(header)
            key = meta.get_param("name", header="Content-Disposition")
            fields[key] = (meta.get_filename(), meta.get_content_type(), data)
        self.server.requests.append((self.headers.get("Authorization"), fields))
        self.send_response(self.server.status)
        self.end_headers()

    def log_message(self, *args):
        pass


class ApiTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "sample.zip"
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Recorder)
        self.server.requests = []
        self.server.status = 201
        thread = threading.Thread(target=self.server.serve_forever, args=(0.02,))
        thread.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(self.server.shutdown)

    def upload(self, **kwargs):
        return hdfs.upload_files_api(
            [(str(self.path), "/incoming/sample.zip")],
            "http://127.0.0.1:{}/upload".format(self.server.server_port),
            "test-only",
            "https://site.example",
            **kwargs
        )

    def test_empty_file_counts_as_complete_without_post(self):
        self.path.write_bytes(b"")
        self.assertEqual(self.upload(), ["/incoming/sample.zip"])
        self.assertEqual(self.server.requests, [])

    def test_default_boundaries_and_exact_bytes(self):
        for size, lengths in [
            (3 * MIB, [3 * MIB]),
            (4 * MIB, [4 * MIB]),
            (4 * MIB + 17, [4 * MIB, 17]),
            (8 * MIB, [4 * MIB, 4 * MIB]),
        ]:
            with self.subTest(size=size):
                self.server.requests.clear()
                data = b"A" * min(size, 4 * MIB) + b"B" * max(0, size - 4 * MIB)
                self.path.write_bytes(data)
                self.assertEqual(self.upload(), ["/incoming/sample.zip"])
                chunks = []
                for auth, fields in self.server.requests:
                    self.assertEqual(auth, "Bearer test-only")
                    self.assertEqual(set(fields), {"site_url", "file_path", "file"})
                    self.assertEqual(fields["file_path"][2], b"/incoming/sample.zip")
                    self.assertEqual(fields["site_url"][2], b"https://site.example")
                    name, mime, contents = fields["file"]
                    self.assertEqual((name, mime), ("sample.zip", "application/zip"))
                    chunks.append(contents)
                self.assertEqual([len(x) for x in chunks], lengths)
                self.assertEqual(b"".join(chunks), data)

    def test_zip_reassembled_in_request_order(self):
        data = bytes(range(256)) * 16384 + b"tail"
        with zipfile.ZipFile(self.path, "w", compression=zipfile.ZIP_STORED) as zf:
            zf.writestr("report.bin", data)
        self.upload()
        self.assertEqual(len(self.server.requests), 2)
        joined = b"".join(fields["file"][2] for _, fields in self.server.requests)
        self.assertEqual(joined, self.path.read_bytes())
        with zipfile.ZipFile(io.BytesIO(joined)) as zf:
            self.assertIsNone(zf.testzip())
            self.assertEqual(zf.read("report.bin"), data)

    def test_non_default_chunk_and_binary_bytes(self):
        data = bytes(range(256)) * 4096 + b"\r\n\x00"
        self.path.write_bytes(data)
        self.upload(chunk_size_mb=1)
        blocks = [fields["file"][2] for _, fields in self.server.requests]
        self.assertEqual([len(block) for block in blocks], [MIB, 3])
        self.assertEqual(b"".join(blocks), data)

    def test_http_error_stops_remaining_chunks(self):
        self.server.status = 503
        self.path.write_bytes(b"a" * (MIB + 1))
        with self.assertRaisesRegex(RuntimeError, "503"):
            self.upload(chunk_size_mb=1)
        self.assertEqual(len(self.server.requests), 1)

    def test_invalid_configuration_never_sends(self):
        for options in [{"max_concurrency": 0}, {"chunk_size_mb": 0},
                        {"chunk_size_mb": 2 ** 44}]:
            with self.assertRaises((ValueError, OverflowError)):
                self.upload(**options)
        self.assertFalse(self.server.requests)

    def test_budget_does_not_change_multipart_chunk_size(self):
        self.path.write_bytes(b"a" * (4 * MIB + 1))
        with self.assertRaises(ValueError):
            self.upload(memory_budget_mb=2)
        self.assertEqual(self.server.requests, [])
        self.upload(memory_budget_mb=4, adaptive=True)
        self.assertEqual([len(f["file"][2]) for _, f in self.server.requests], [4 * MIB, 1])

    def test_typed_http_and_local_errors(self):
        with self.assertRaises(hdfs.LocalIoError):
            self.upload()
        self.path.write_bytes(b"a")
        self.server.status = 403
        with self.assertRaises(hdfs.HttpError):
            self.upload()
        self.assertTrue(issubclass(hdfs.HttpError, RuntimeError))

    def test_cancelled_before_start(self):
        self.path.write_bytes(b"a")
        token = hdfs.CancellationToken()
        token.cancel()
        self.assertTrue(token.cancelled)
        with self.assertRaises(hdfs.CancelledError):
            self.upload(cancel_token=token)
        self.assertFalse(self.server.requests)

    def test_fork_after_initialization_is_rejected(self):
        if not hasattr(os, "fork"):
            self.skipTest("fork available only on Unix")
        self.path.write_bytes(b"x")
        self.upload()
        pid = os.fork()
        if pid == 0:
            try:
                self.upload()
            except RuntimeError as exc:
                os._exit(0 if "fork" in str(exc) else 2)
            except BaseException:
                os._exit(3)
            os._exit(4)
        _, status = os.waitpid(pid, 0)
        self.assertEqual(status, 0)

    def test_bad_ca_bundle_stops_upload(self):
        self.path.write_bytes(b"")
        with patch.dict(os.environ, {"HDFS_FAST_DL_CA_BUNDLE": str(self.path)}):
            with self.assertRaisesRegex(RuntimeError, "no certificates"):
                self.upload()
        self.assertFalse(self.server.requests)


class BindingTests(unittest.TestCase):
    args = ("127.0.0.1", 1, [], "out.zip")

    def test_documented_arguments(self):
        # Reaching the empty-input check means Python accepted the signature.
        with self.assertRaisesRegex(RuntimeError, "hdfs_paths"):
            hdfs.download_and_zip(*self.args)
        for key in ("inner_names", "inner_name"):
            with self.assertRaisesRegex(RuntimeError, "hdfs_paths"):
                hdfs.download_and_split_rows(*self.args, **{key: ["data.csv"]})

    def test_ambiguous_aliases(self):
        with self.assertRaisesRegex(ValueError, "suffix_filter"):
            hdfs.list_files("127.0.0.1", 1, "/", suffix_filters=[], suffix_filter=[])
        with self.assertRaisesRegex(ValueError, "inner_name"):
            hdfs.download_and_split_rows(*self.args, inner_names=[], inner_name=[])

    def test_zero_concurrency_and_chunk_overflow(self):
        for func in (hdfs.download_and_zip, hdfs.download_and_split_rows):
            for options in [{"concurrency": 0}, {"chunk_size_mb": 0},
                            {"chunk_size_mb": 2 ** 44}]:
                with self.assertRaises(ValueError):
                    func(*self.args, **options)
        with self.assertRaises(ValueError):
            hdfs.upload_files("127.0.0.1", 1, [], concurrency=0)

    def test_encryption_enum_and_resource_snapshot(self):
        self.assertEqual(hdfs.Encryption.AES, hdfs.Encryption.AES256)
        for mode in [hdfs.Encryption.AES128, hdfs.Encryption.ZIPCRYPTO]:
            with self.assertRaisesRegex(RuntimeError, "hdfs_paths"):
                hdfs.download_and_zip(*self.args, password="demo", encryption=mode)
        self.assertIn("cpu_quota", hdfs.resource_snapshot())
        self.assertIn("memory_current_bytes", hdfs.resource_snapshot())

    def test_reject_invalid_archive_settings(self):
        for options in [{"compression_level": 10}, {"encryption": "aes"},
                        {"password": "demo", "encryption": "typo"}]:
            with self.assertRaises(ValueError):
                hdfs.download_and_zip(*self.args, **options)


if __name__ == "__main__":
    unittest.main()
