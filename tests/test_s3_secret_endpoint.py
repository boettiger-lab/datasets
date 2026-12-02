"""S3 credentials go only to the endpoint they belong to (#384).

A DuckDB connection with no S3 secret of its own takes ``AWS_ACCESS_KEY_ID``
from the environment and signs requests to AWS. In 0.22.0 the convert step's
write connection had none, so an NRP key was offered to Amazon. These tests
serve ``s3://`` sources from a local, path-style fake S3 store and require
every read to land there.
"""

import ast
import re
import threading
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import duckdb
import pytest

import cng_datasets
from cng_datasets.k8s.armada import _plan_chunk_count
from cng_datasets.storage.s3 import DEFAULT_S3_ENDPOINT, s3_endpoint
from cng_datasets.vector import convert_to_parquet as ctp

S3_ENV = ("AWS_S3_ENDPOINT", "AWS_PUBLIC_ENDPOINT", "AWS_HTTPS",
          "AWS_VIRTUAL_HOSTING", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
          "AWS_REGION", "AWS_DEFAULT_REGION", "AWS_SESSION_TOKEN",
          "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3")


class _FakeS3(BaseHTTPRequestHandler):
    """Path-style GET/HEAD with Range, enough for DuckDB's httpfs."""

    protocol_version = "HTTP/1.1"
    objects: dict = {}
    seen: list = []

    def log_message(self, *args):
        pass

    def _serve(self):
        self.seen.append((self.command, self.path,
                          "Authorization" in self.headers))
        data = self.objects.get(self.path.split("?")[0])
        if data is None:
            status, body, headers = 404, b"<Error><Code>NoSuchKey</Code></Error>", []
        else:
            status, body = 200, data
            headers = [("Accept-Ranges", "bytes"), ("ETag", '"cng"'),
                       ("Last-Modified", formatdate(usegmt=True)),
                       ("Content-Type", "application/octet-stream")]
            rng = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers.get("Range", ""))
            if rng and self.command == "GET":
                start = int(rng[1])
                end = min(int(rng[2]) if rng[2] else len(data) - 1, len(data) - 1)
                status, body = 206, data[start:end + 1]
                headers.append(("Content-Range", f"bytes {start}-{end}/{len(data)}"))
        self.send_response(status)
        for k, v in headers:
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))  # HEAD: the object's
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(body)

    do_GET = do_HEAD = _serve


@pytest.fixture
def fake_s3(monkeypatch):
    """A local S3 store holding the job's credentials, as in a generated pod."""
    for name in S3_ENV:
        monkeypatch.delenv(name, raising=False)
    _FakeS3.objects, _FakeS3.seen = {}, []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _FakeS3)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv("AWS_S3_ENDPOINT", f"127.0.0.1:{server.server_port}")
    monkeypatch.setenv("AWS_HTTPS", "FALSE")
    monkeypatch.setenv("AWS_VIRTUAL_HOSTING", "FALSE")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "CNG384NOTANAWSKEY")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "not-a-secret")
    # The job's signed read is the path under test; don't ask GDAL first.
    monkeypatch.setattr(ctp, "_signed_s3_readable", lambda key: True)
    yield _FakeS3
    server.shutdown()
    server.server_close()


def _points_parquet(tmp_path) -> bytes:
    path = tmp_path / "src.parquet"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute(f"COPY (SELECT i AS n, ST_Point(i, i) AS geom FROM range(7) t(i)) "
                f"TO '{path}' (FORMAT parquet)")
    con.close()
    return path.read_bytes()


def _assert_all_reads_local(store, key):
    reads = [s for s in store.seen if s[1].startswith(key)]
    assert reads, "the source was never read from the job's endpoint"
    assert all(signed for _, _, signed in reads)


@pytest.mark.timeout(120)
@pytest.mark.parametrize("spatial_order", [True, False])
def test_parquet_s3_source_read_from_job_endpoint(fake_s3, tmp_path, spatial_order):
    fake_s3.objects["/b/raw/src.parquet"] = _points_parquet(tmp_path)
    out = tmp_path / "out.parquet"
    ctp.process_parquet_input("s3://b/raw/src.parquet", str(out),
                              progress=False, spatial_order=spatial_order)
    assert duckdb.connect().execute(f"SELECT count(*) FROM '{out}'").fetchone()[0] == 7
    _assert_all_reads_local(fake_s3, "/b/raw/src.parquet")


@pytest.mark.timeout(120)
def test_csv_s3_source_read_from_job_endpoint(fake_s3, tmp_path):
    fake_s3.objects["/b/raw/pts.csv"] = (
        "name,lat,lon\n" + "".join(f"p{i},{i}.5,{i}.25\n" for i in range(5))
    ).encode()
    out = tmp_path / "out.parquet"
    ctp.process_csv_input("s3://b/raw/pts.csv", str(out), progress=False)
    assert duckdb.connect().execute(f"SELECT count(*) FROM '{out}'").fetchone()[0] == 5
    _assert_all_reads_local(fake_s3, "/b/raw/pts.csv")


@pytest.mark.parametrize("value", [None, "", "  "])
def test_endpoint_is_never_empty(monkeypatch, value):
    """An empty DuckDB ENDPOINT means AWS's; an unset one means NRP's here."""
    if value is None:
        monkeypatch.delenv("AWS_S3_ENDPOINT", raising=False)
    else:
        monkeypatch.setenv("AWS_S3_ENDPOINT", value)
    assert s3_endpoint() == DEFAULT_S3_ENDPOINT


def test_endpoint_from_environment(monkeypatch):
    monkeypatch.setenv("AWS_S3_ENDPOINT", "rook-ceph-rgw-nautiluss3.rook")
    assert s3_endpoint() == "rook-ceph-rgw-nautiluss3.rook"


@pytest.mark.parametrize("endpoint", ["", "  "])
def test_armada_plan_read_fails_closed_without_endpoint(endpoint):
    with pytest.raises(ValueError, match="No S3 endpoint"):
        _plan_chunk_count("s3://b/plan.parquet", endpoint)


def _connect_calls(fn):
    for node in ast.walk(fn):
        if not isinstance(node, ast.Call):
            continue
        f = node.func
        if (isinstance(f, ast.Attribute) and f.attr == "connect"
                and isinstance(f.value, ast.Name) and f.value.id == "duckdb"):
            yield node
        elif isinstance(f, ast.Name) and f.id == "setup_duckdb_connection":
            yield node


def test_every_duckdb_connection_scopes_its_s3_secret():
    """Each DuckDB connection in the package sets an endpoint-bound secret.

    A function that opens one must call configure_s3_credentials, create its
    own secret with an ENDPOINT, or say on the connect line, after
    ``# s3-secret:``, why it needs none.
    """
    root = Path(cng_datasets.__file__).parent
    missing = []
    for path in sorted(root.rglob("*.py")):
        text = path.read_text()
        lines = text.splitlines()
        for fn in ast.walk(ast.parse(text)):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            body = "\n".join(lines[fn.lineno - 1:fn.end_lineno])
            scoped = ("configure_s3_credentials(" in body
                      or ("CREATE OR REPLACE SECRET" in body and "ENDPOINT" in body))
            for call in _connect_calls(fn):
                if scoped or "# s3-secret:" in lines[call.lineno - 1]:
                    continue
                missing.append(f"{path.relative_to(root.parent)}:{call.lineno}")
    assert not missing, (
        "DuckDB connections with no endpoint-bound S3 secret (#384): "
        + ", ".join(sorted(set(missing))))
