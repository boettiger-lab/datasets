"""
Measured resource use of a vector hex fan-out (issue #382).

Each vector hex pod records a usage marker beside its chunk, with the plan's
estimate for that chunk; repartition summarises the markers into
``<dataset>.usage.json`` with memory fitted against the estimate.
"""

import json
import tempfile
from pathlib import Path

import duckdb
import pytest
import yaml

from cng_datasets.vector.chunk_plan import run_plan
from cng_datasets.vector.h3_tiling import process_vector_chunks
from cng_datasets.vector.repartition import repartition_by_h0

GIB = 2 ** 30
BASELINE = 0.5 * GIB
PER_CELL = 200 * 2 ** 10      # 200 KiB per estimated cell, so the fit is visible


def _source(tmp: Path) -> str:
    """Boxes of growing size, so chunks span a range of estimated cells."""
    src = str(tmp / "src.parquet")
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute(f"""
        COPY (
            SELECT i AS id, 'f' || i AS name,
                   ST_MakeEnvelope(10 * i, 0, 10 * i + 0.05 * (i + 1), 0.05 * (i + 1)) AS geom
            FROM range(8) t(i)
        ) TO '{src}' (FORMAT PARQUET)
    """)
    con.close()
    return src


def _fake_usage(monkeypatch, plan_url):
    """Stand in for the cgroup: peak memory linear in the chunk's estimate."""
    import cng_datasets.h3_chunks as h3c
    import cng_datasets.vector.h3_tiling as tiling

    seen = {}
    real_record = tiling.record_vector_chunk_usage

    def record(processor, chunk_id, output_file):
        est = processor.chunk_est_cells
        peak = int(BASELINE + PER_CELL * est)
        monkeypatch.setattr(h3c, "pod_usage", lambda: dict(
            mem_limit_bytes=8 * GIB, peak_bytes=peak, anon_peak_bytes=peak,
            cpu_request=1.0, cpu_mean=0.9, elapsed_s=12.0, workers=None))
        seen[chunk_id] = est
        real_record(processor, chunk_id, output_file)

    monkeypatch.setattr(tiling, "record_vector_chunk_usage", record)
    return seen


def _hex_all(src, chunks, plan_url, n):
    for i in range(n):
        process_vector_chunks(input_url=src, output_url=str(chunks), chunk_id=i,
                              h3_resolution=7, parent_resolutions=[0],
                              plan_url=plan_url)


class TestChunkMarker:
    @pytest.mark.timeout(120)
    def test_marker_carries_plan_figures_and_usage(self, tmp_path, monkeypatch):
        src = _source(tmp_path)
        plan_url = str(tmp_path / "_hex_plan.parquet")
        plan = run_plan(src, plan_url, h3_resolution=7, cells_per_chunk=500,
                        termination_log=None)
        chunks = tmp_path / "chunks"
        chunks.mkdir()
        _fake_usage(monkeypatch, plan_url)
        _hex_all(src, chunks, plan_url, 1)

        con = duckdb.connect()
        row = con.execute(f"""
            SELECT chunk_index, row_count, est_cells, cells_written, h3_resolution,
                   polyfill, peak_bytes, cpu_request
            FROM read_parquet('{chunks}/_manifest/chunk-0.parquet')
        """).fetchone()
        written = con.execute(
            f"SELECT count(*) FROM read_parquet('{chunks}/chunk_000000.parquet')"
        ).fetchone()[0]
        first = plan.chunks[0]
        assert row[0] == 0
        assert row[1] == first.row_count
        assert row[2] == pytest.approx(first.est_cells)
        assert row[3] == written > 0
        assert row[4] == 7 and row[5] == "centre"
        assert row[6] == int(BASELINE + PER_CELL * first.est_cells)
        assert row[7] == 1.0

    @pytest.mark.timeout(120)
    def test_a_failed_record_does_not_fail_the_chunk(self, tmp_path, monkeypatch):
        import cng_datasets.h3_chunks as h3c
        src = _source(tmp_path)
        chunks = tmp_path / "chunks"
        chunks.mkdir()

        def broken():
            raise OSError("no cgroup")
        monkeypatch.setattr(h3c, "pod_usage", broken)
        out = process_vector_chunks(input_url=src, output_url=str(chunks), chunk_id=0,
                                    h3_resolution=7, parent_resolutions=[0], chunk_size=4)
        assert out and Path(out[0]).exists()
        assert not (chunks / "_manifest").exists()


class TestUsageSidecar:
    @pytest.mark.timeout(240)
    def test_repartition_writes_usage_with_a_fit(self, tmp_path, monkeypatch):
        src = _source(tmp_path)
        plan_url = str(tmp_path / "_hex_plan.parquet")
        plan = run_plan(src, plan_url, h3_resolution=7, cells_per_chunk=500,
                        termination_log=None)
        assert len(plan.chunks) >= 3
        chunks = tmp_path / "chunks"
        chunks.mkdir()
        _fake_usage(monkeypatch, plan_url)
        _hex_all(src, chunks, plan_url, len(plan.chunks))

        usage_out = tmp_path / "ds.usage.json"
        shape = {"workflow": "vector", "h3_resolution": 7, "polyfill": "centre"}
        repartition_by_h0(chunks_dir=str(chunks), output_dir=str(tmp_path / "hex"),
                          source_parquet=src, cleanup=False,
                          usage_out=str(usage_out), shape=shape)

        doc = json.loads(usage_out.read_text())
        assert doc["shape"] == shape
        usage = doc["usage"]
        assert usage["chunks"] == len(plan.chunks)
        assert "suggested_workers" not in usage
        assert "--hex-workers" not in usage["suggested_flags"]
        fit = usage["memory_fit"]
        assert fit["chunks"] == len(plan.chunks)
        assert fit["memory"] == "anonymous"
        assert fit["baseline_gib"] == pytest.approx(BASELINE / GIB, rel=1e-3)
        assert fit["gib_per_million_cells"] == pytest.approx(PER_CELL * 1e6 / GIB, rel=1e-3)
        assert fit["max_est_cells"] == pytest.approx(max(c.est_cells for c in plan.chunks))
        assert fit["cells_written_per_estimated"] > 0

        # The markers are not hexed as data.
        con = duckdb.connect()
        n = con.execute(f"SELECT count(*) FROM read_parquet('{tmp_path}/hex/**/*.parquet')"
                        ).fetchone()[0]
        expect = con.execute(f"SELECT count(*) FROM read_parquet('{chunks}/*.parquet')"
                             ).fetchone()[0]
        assert n == expect

    @pytest.mark.timeout(120)
    def test_no_markers_no_sidecar(self, tmp_path):
        src = _source(tmp_path)
        chunks = tmp_path / "chunks"
        chunks.mkdir()
        process_vector_chunks(input_url=src, output_url=str(chunks), chunk_id=0,
                              h3_resolution=7, parent_resolutions=[0], chunk_size=8)
        # Outside a bounded cgroup the marker carries no usage; drop it to model
        # a build from before #382 as well.
        for p in (chunks / "_manifest").glob("*"):
            p.unlink()
        usage_out = tmp_path / "ds.usage.json"
        repartition_by_h0(chunks_dir=str(chunks), output_dir=str(tmp_path / "hex"),
                          source_parquet=src, cleanup=False, usage_out=str(usage_out))
        assert not usage_out.exists()
        assert list((tmp_path / "hex").glob("h0=*/data_0.parquet"))


class TestGeneratedRepartition:
    @pytest.mark.timeout(10)
    def test_repartition_records_usage_and_shape(self):
        from cng_datasets.k8s.workflows import generate_dataset_workflow
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="mydata/fee",
                source_urls="https://s3-west.nrp-nautilus.io/public-test/raw/x.gpkg",
                bucket="public-test",
                output_dir=tmpdir,
                h3_resolution=9,
                polyfill="overlap",
            )
            job = yaml.safe_load((Path(tmpdir) / "mydata-fee-repartition.yaml").read_text())
        script = job["spec"]["template"]["spec"]["containers"][0]["command"][-1]
        assert "--usage-out s3://public-test/mydata/fee.usage.json" in script
        shape = json.loads(script.split("--build-shape ", 1)[1].strip().strip("'"))
        assert shape["workflow"] == "vector"
        assert shape["h3_resolution"] == 9
        assert shape["polyfill"] == "overlap"
        assert shape["cells_per_chunk"] is not None
        assert shape["source"] == ["https://s3-west.nrp-nautilus.io/public-test/raw/x.gpkg"]
