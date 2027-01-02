"""Integration against loopback only. Run using tests/run_webhdfs.sh."""
import gzip
import json
import os
import signal
import tempfile
import threading
import time
import unittest
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

import hdfs_fast_dl as h

MIB = 1024 * 1024
SOURCES = {
    "/data #1.bin": b"A" * MIB + b"B" * MIB + b"tail",
    "/empty": b"",
    "/lines.csv.gz": gzip.compress(b"id\r\n1\r\n2\r\n") + gzip.compress(b"3\n4"),
    "/bad.csv.gz": b"not gzip",
    "/bigline.csv": b"header\n" + b"A" * (MIB + 1),
}

class Handler(BaseHTTPRequestHandler):
    def reply(self, data=b"", status=200):
        if isinstance(data, dict):
            data = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        op = q["op"][0]
        path = unquote(u.path)
        if path.startswith("/webhdfs/v1/"):
            if self.headers.get("Authorization") != "Negotiate dGVzdC1maXh0dXJl":
                return self.reply(status=401)
            key = path[len("/webhdfs/v1"):]
            if op == "LISTSTATUS":
                return self.reply({"FileStatuses":{"FileStatus":[{"pathSuffix":p[1:],"type":"FILE","length":len(data)} for p,data in SOURCES.items()]}})
            if op == "GETFILESTATUS":
                return self.reply({"FileStatus": {"length": len(SOURCES[key])}})
            if op == "OPEN":
                self.send_response(307)
                self.send_header("Location", "http://127.0.0.1:{}{}".format(
                    self.server.server_port, self.path.replace("/webhdfs/v1/", "/data/")))
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
        key = path[len("/data"):]
        offset, length = int(q["offset"][0]), int(q["length"][0])
        with self.server.lock:
            item = (key, offset)
            self.server.calls[item] = self.server.calls.get(item, 0) + 1
            n = self.server.calls[item]
        self.server.started.set()
        if self.server.slow:
            time.sleep(0.5)
        if self.server.fail_status and offset == 0 and n <= self.server.fail_count:
            return self.reply(status=self.server.fail_status)
        data = SOURCES[key][offset:offset + length]
        if self.server.short and offset == 0 and n == 1:
            data = data[:-1]
        return self.reply(data)
    def do_PUT(self):
        u=urlparse(self.path)
        path=unquote(u.path)
        if path.startswith("/webhdfs/v1/"):
            if self.headers.get("Authorization") != "Negotiate dGVzdC1maXh0dXJl":
                return self.reply(status=401)
            self.send_response(307)
            self.send_header("Location", "http://127.0.0.1:{}{}".format(
                self.server.server_port, self.path.replace("/webhdfs/v1/", "/data/")))
            self.send_header("Content-Length","0")
            self.end_headers()
        else:
            self.server.uploads[path[len("/data"):]]=self.rfile.read(int(self.headers["Content-Length"]))
            self.reply(status=201)
    def log_message(self, *args):
        pass

@unittest.skipUnless(os.environ.get("HDFS_TEST_GSS_FIXTURE") == "1", "requires isolated fixture script")
class WebHdfsTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.path = Path(self.folder.name) / "out.zip"
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.calls = {}
        self.server.uploads = {}
        self.server.lock = threading.Lock()
        self.server.started = threading.Event()
        self.server.fail_status = None
        self.server.fail_count = 0
        self.server.short = False
        self.server.slow = False
        t = threading.Thread(target=self.server.serve_forever, args=(0.02,))
        t.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(t.join)
        self.addCleanup(self.server.shutdown)

    def run_zip(self, mode="disk", keys=None, **kw):
        args = dict(zip_mode=mode, use_https=False, show_progress=False,
                    memory_budget_mb=2, chunk_size_mb=1, concurrency=4,
                    compression_level=0, download_retries=2)
        args.update(kw)
        return h.download_and_zip("127.0.0.1", self.server.server_port,
                                  keys or ["/data #1.bin", "/empty"], str(self.path), **args)

    def assert_clean(self):
        self.assertEqual(set(Path(self.folder.name).iterdir()), {self.path})

    def test_list_and_upload(self):
        args=dict(host="127.0.0.1",port=self.server.server_port,use_https=False)
        found=h.list_files(hdfs_dir="/",suffix_filters=[".bin"],**args)
        self.assertEqual(found,[("/data #1.bin","data #1.bin",len(SOURCES["/data #1.bin"]))])
        self.path.write_bytes(b"test data"*200000)
        size=h.upload_files(file_pairs=[(str(self.path),"/out #1.zip")],show_progress=False,
                             memory_budget_mb=2,concurrency=2,**args)
        self.assertEqual(size,self.path.stat().st_size)
        self.assertEqual(self.server.uploads["/out #1.zip"],self.path.read_bytes())

    def test_corrupt_gzip_preserves_output(self):
        self.path.write_bytes(b"previous")
        with self.assertRaises(h.ArchiveError):
            h.download_and_split_rows("127.0.0.1",self.server.server_port,
                ["/bad.csv.gz"],str(self.path),use_https=False,show_progress=False,zip_mode="streaming")
        self.assertEqual(self.path.read_bytes(),b"previous")
        self.assert_clean()

    def test_disk_and_streaming_bytes_and_order(self):
        for mode in ("disk", "streaming"):
            with self.subTest(mode=mode):
                self.assertEqual(self.run_zip(mode), len(SOURCES["/data #1.bin"]))
                with zipfile.ZipFile(self.path) as z:
                    self.assertEqual(z.namelist(), ["data #1.bin", "empty"])
                    self.assertEqual(z.read("data #1.bin"), SOURCES["/data #1.bin"])
                    self.assertIsNone(z.testzip())
                self.assert_clean()

    def test_retry_transient_and_short_chunk(self):
        for mode, status, short in (("disk", 503, False), ("streaming", None, True)):
            self.server.calls.clear()
            self.server.fail_status = status
            self.server.fail_count = 1
            self.server.short = short
            self.run_zip(mode)
            self.assertEqual(self.server.calls[("/data #1.bin", 0)], 2)
            with zipfile.ZipFile(self.path) as z:
                self.assertEqual(z.read("data #1.bin"), SOURCES["/data #1.bin"])

    def test_permanent_http_error_no_retry_and_preserve_output(self):
        self.path.write_bytes(b"previous")
        self.server.fail_status = 403
        self.server.fail_count = 99
        with self.assertRaises(h.HttpError):
            self.run_zip("streaming")
        self.assertEqual(self.server.calls[("/data #1.bin", 0)], 1)
        self.assertEqual(self.path.read_bytes(), b"previous")
        self.assert_clean()

    def test_retry_exhaustion(self):
        self.path.write_bytes(b"previous")
        self.server.fail_status = 503
        self.server.fail_count = 99
        with self.assertRaises(h.HttpError):
            self.run_zip("streaming", download_retries=1)
        self.assertEqual(self.server.calls[("/data #1.bin", 0)], 2)
        self.assertEqual(self.path.read_bytes(), b"previous")
        self.assert_clean()

    def test_split_gzip_both_modes(self):
        for mode in ("disk", "streaming"):
            n = h.download_and_split_rows("127.0.0.1", self.server.server_port,
                    ["/lines.csv.gz"], str(self.path), rows_per_file=2,
                    zip_mode=mode, use_https=False, show_progress=False,
                    memory_budget_mb=2, chunk_size_mb=1, inner_names=["report.csv"])
            self.assertEqual(n, 2)
            with zipfile.ZipFile(self.path) as z:
                self.assertEqual(z.read("report_part001.csv"), b"id\r\n1\r\n2\r\n")
                self.assertEqual(z.read("report_part002.csv"), b"id\r\n3\n4")
            self.assert_clean()

    def test_long_line_bound(self):
        self.path.write_bytes(b"previous")
        with self.assertRaises(h.ResourceError):
            h.download_and_split_rows("127.0.0.1", self.server.server_port,
                    ["/bigline.csv"], str(self.path), use_https=False, show_progress=False,
                    zip_mode="streaming", memory_budget_mb=2, chunk_size_mb=1)
        self.assertEqual(self.path.read_bytes(), b"previous")
        self.assert_clean()

    def test_cancel_during_download_both_modes(self):
        for mode in ("disk", "streaming"):
            self.server.started.clear()
            self.path.write_bytes(b"previous")
            self.server.slow = True
            token = h.CancellationToken()
            t = threading.Thread(target=lambda: (self.server.started.wait(3), token.cancel()))
            t.start()
            try:
                with self.assertRaises(h.CancelledError):
                    self.run_zip(mode, cancel_token=token)
            finally:
                t.join()
            self.assertEqual(self.path.read_bytes(), b"previous")
            self.assert_clean()

    def test_keyboard_interrupt_cleanup(self):
        self.path.write_bytes(b"previous")
        self.server.slow = True
        t = threading.Thread(target=lambda: (self.server.started.wait(3), os.kill(os.getpid(), signal.SIGINT)))
        t.start()
        try:
            with self.assertRaises(KeyboardInterrupt):
                self.run_zip("streaming")
        finally:
            t.join()
        self.assertEqual(self.path.read_bytes(), b"previous")
        self.assert_clean()

if __name__ == "__main__":
    unittest.main()
