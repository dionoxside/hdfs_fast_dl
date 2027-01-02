#!/usr/bin/env bash
# Only for loopback tests. Never export this LD_LIBRARY_PATH to production.
set -euo pipefail
cd "$(dirname "$0")"
fixture="$(mktemp -d)"
trap 'rm -rf "$fixture"' EXIT
cc -shared -fPIC -o "$fixture/libgssapi_krb5.so.2" fixtures/mock_gss.c
HDFS_TEST_GSS_FIXTURE=1 LD_LIBRARY_PATH="$fixture${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" "${PYTHON:-python3}" -m unittest -v test_webhdfs
