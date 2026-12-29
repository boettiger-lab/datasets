"""Coarse hex rollups (#391)."""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from cng_datasets.rollup import parse_unions, rollup_partition, run_rollup
from cng_datasets.vector.h3_tiling import setup_duckdb_connection


@pytest.fixture(scope="module")
def con():
    c = setup_duckdb_connection(extensions=[])
    yield c
    c.close()


def _cells(con, parent_res5_index=0):
    """A res-5 cell inside the first h0 cell, and its 49 res-7 children."""
    h0 = con.execute("SELECT min(c) FROM (SELECT unnest(h3_get_res0_cells())::UBIGINT c)"
                     ).fetchone()[0]
    p5 = con.execute(f"SELECT h3_cell_to_center_child({h0}::UBIGINT, 5)").fetchone()[0]
    kids = [r[0] for r in con.execute(
        f"SELECT unnest(h3_cell_to_children({p5}::UBIGINT, 7))").fetchall()]
    return int(h0), int(p5), kids


def _write_hex(con, path: Path, rows, columns):
    """rows: tuples matching *columns*; h7, h6, h0 are filled from the cell."""
    path.parent.mkdir(parents=True, exist_ok=True)
    values = ", ".join("(" + ", ".join(repr(v) if not isinstance(v, float) or v == v
                                       else "'NaN'::DOUBLE" for v in r) + ")" for r in rows)
    names = ", ".join(columns)
    con.execute(f"""
        COPY (SELECT h7::UBIGINT AS h7, h3_cell_to_parent(h7::UBIGINT, 6) AS h6,
                     h3_cell_to_parent(h7::UBIGINT, 0) AS h0, * EXCLUDE (h7)
              FROM (VALUES {values}) t({names}))
        TO '{path}' (FORMAT PARQUET)""")


@pytest.fixture
def layer(tmp_path, con):
    """Three features over one res-5 cell's 49 res-7 children."""
    h0, p5, kids = _cells(con)
    rows = []
    for k in kids:                         # A covers every cell, half of each
        rows.append((k, "A", 0.5, 1.0))
    for k in kids[:10]:                    # B overlaps A in 10 cells
        rows.append((k, "B", 0.4, 2.0))
    rows.append((kids[0], "C", 1.0, float("nan")))
    hex_dir = tmp_path / "ds" / "hex"
    _write_hex(con, hex_dir / f"h0={h0}" / "data_0.parquet", rows,
               ["h7", "kind", "cover_frac", "value"])
    return dict(hex=str(hex_dir), out=str(tmp_path / "ds" / "rollup"), h0=h0, p5=p5,
                kids=kids, tmp=tmp_path)


def _read(con, layer, extra=""):
    return con.execute(f"SELECT * FROM read_parquet('{layer['out']}/h0={layer['h0']}/data_0.parquet') {extra}"
                       ).fetchdf()


class TestCoverage:
    def test_one_row_per_cell_over_the_whole_layer(self, con, layer):
        s = rollup_partition(layer["hex"], layer["out"], 5, layer["h0"], con=con)
        df = _read(con, layer)
        assert list(df.columns) == ["h5", "n_h7", "covered_km2", "covered_share", "h0"]
        assert len(df) == 1 and df.h5[0] == layer["p5"]
        assert df.n_h7[0] == 49
        # max of overlapping fractions: kids[0] is 1.0 (C), 9 cells 0.5 (A over B's 0.4)
        area = con.execute(f"SELECT SUM(h3_cell_area(k::UBIGINT, 'km^2')) FROM "
                           f"(SELECT unnest({layer['kids']}) k)").fetchone()[0]
        a0 = con.execute(f"SELECT h3_cell_area({layer['kids'][0]}::UBIGINT, 'km^2')").fetchone()[0]
        assert df.covered_km2[0] == pytest.approx(0.5 * (area - a0) + a0)
        assert df.covered_share[0] == pytest.approx(df.covered_km2[0] / area)
        assert s["native_resolution"] == 7 and s["fraction_column"] == "cover_frac"

    def test_sum_combine_caps_at_one(self, con, layer):
        rollup_partition(layer["hex"], layer["out"], 6, layer["h0"], con=con,
                         cover_combine="sum")
        df = _read(con, layer)
        assert (df.covered_share <= 1 + 1e-9).all()
        maxed = rollup_partition(layer["hex"], layer["out"] + "-max", 6, layer["h0"], con=con)
        got_max = con.execute(f"SELECT sum(covered_km2) FROM '{layer['out']}-max/h0={layer['h0']}/data_0.parquet'").fetchone()[0]
        assert df.covered_km2.sum() > got_max      # 0.5+0.4 > max 0.5 where A and B overlap

    def test_groups_and_unions(self, con, layer):
        rollup_partition(layer["hex"], layer["out"], 5, layer["h0"], con=con,
                         group_column="kind", unions=[("All", "TRUE"), ("AB", "kind IN ('A','B')")])
        df = _read(con, layer).set_index("rollup_group")
        assert sorted(df.index) == ["A", "AB", "All", "B", "C"]
        assert df.loc["A", "n_h7"] == 49 and df.loc["B", "n_h7"] == 10
        assert df.loc["C", "n_h7"] == 1 and df.loc["All", "n_h7"] == 49
        area = con.execute(f"SELECT SUM(h3_cell_area(k::UBIGINT, 'km^2')) FROM "
                           f"(SELECT unnest({layer['kids']}) k)").fetchone()[0]
        a0 = con.execute(f"SELECT h3_cell_area({layer['kids'][0]}::UBIGINT, 'km^2')").fetchone()[0]
        assert df.loc["C", "covered_km2"] == pytest.approx(a0)
        assert df.loc["C", "covered_share"] == pytest.approx(a0 / area)

    def test_where_and_whole_cells(self, con, layer):
        rollup_partition(layer["hex"], layer["out"], 6, layer["h0"], con=con,
                         where="kind = 'B'", fraction_column=None)
        df = _read(con, layer)
        assert df.n_h7.sum() == 10
        assert ((df.covered_share > 0) & (df.covered_share <= 1 + 1e-9)).all()

    def test_parent_column_is_computed_when_absent(self, con, layer):
        rollup_partition(layer["hex"], layer["out"], 4, layer["h0"], con=con)
        df = _read(con, layer)
        p4 = con.execute(f"SELECT h3_cell_to_parent({layer['p5']}::UBIGINT, 4)").fetchone()[0]
        assert list(df.h4) == [p4]

    def test_resolution_must_be_coarser(self, con, layer):
        with pytest.raises(ValueError, match="below the native"):
            rollup_partition(layer["hex"], layer["out"], 7, layer["h0"], con=con)

    def test_missing_partition_writes_nothing(self, con, layer):
        assert rollup_partition(layer["hex"], layer["out"], 5, 1234, con=con) is None
        assert not Path(layer["out"]).exists()


class TestSum:
    def test_sums_skip_nan(self, con, layer):
        rollup_partition(layer["hex"], layer["out"], 5, layer["h0"], con=con,
                         value_column="value", group_column="kind")
        df = _read(con, layer).set_index("rollup_group")
        assert df.loc["A", "value"] == pytest.approx(49.0)
        assert df.loc["B", "value"] == pytest.approx(20.0)
        assert "C" not in df.index        # its only value is NaN
        assert df.loc["A", "n_h7"] == 49
        assert "covered_km2" not in df.columns


class TestRunAndStac:
    def test_index_picks_the_h0_cell_and_writes_the_asset(self, con, layer):
        dataset = str(Path(layer["hex"]).parent)
        out = run_rollup(dataset, [5, 6], index=0, group_column="kind",
                         unions=parse_unions(["All=TRUE"]), public_base="https://example.org")
        assert set(out) == {5, 6} and out[5]["rows"] == 4
        asset = json.loads((Path(dataset) / "rollup-h6.stac-asset.json").read_text())
        assert asset["href"].endswith("/ds/rollup-h6/h0=*/data_0.parquet")
        assert asset["href"].startswith("https://example.org/")
        assert asset["h3:native_resolution"] == 6
        assert [c["name"] for c in asset["table:columns"]] == [
            "h6", "rollup_group", "n_h7", "covered_km2", "covered_share", "h0"]
        assert "rollup_group = '<group>'" in asset["description"]
        assert [c["type"] for c in asset["table:columns"]] == [
            "uint64", "string", "int32", "double", "double", "int64"]

    def test_an_index_with_no_partition_exits_cleanly(self, con, layer):
        dataset = str(Path(layer["hex"]).parent)
        assert run_rollup(dataset, [5], index=121) == {5: None}

    def test_cli(self, layer):
        from cng_datasets.cli import main
        dataset = str(Path(layer["hex"]).parent)
        argv = ["cng-datasets", "rollup", "--dataset-url", dataset, "--resolution", "5",
                "--h0", str(layer["h0"]), "--union", "All=TRUE", "--cover-combine", "sum"]
        with patch.object(sys, "argv", argv):
            main()
        assert (Path(dataset) / "rollup-h5" / f"h0={layer['h0']}" / "data_0.parquet").exists()

    def test_bad_union(self):
        with pytest.raises(ValueError, match="NAME=WHERE"):
            parse_unions(["All"])


class TestWorkflowStep:
    ROLLUP = dict(resolutions=[6, 8], group_column="FLD_ZONE", unions=[("All", "TRUE")],
                  where="STATUS <> 'Proposed'", fraction_column="auto",
                  cover_combine="max", label_column="rollup_group", memory="8Gi")

    def _vector(self, tmp_path, monkeypatch, **kwargs):
        import cng_datasets.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        wf.generate_dataset_workflow(
            dataset_name="flood/zones", source_urls="https://s3-west.nrp-nautilus.io/b/x.gpkg",
            bucket="b", output_dir=str(tmp_path), h3_resolution=10, **kwargs)
        return {p.name: p for p in tmp_path.glob("*.yaml")}

    @pytest.mark.timeout(30)
    def test_vector_rollup_job_and_orchestrator(self, tmp_path, monkeypatch):
        files = self._vector(tmp_path, monkeypatch, rollup=self.ROLLUP)
        job = yaml.safe_load(files["flood-zones-rollup.yaml"].read_text())
        assert job["spec"]["completions"] == 122
        assert job["spec"]["completionMode"] == "Indexed"
        cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
        assert ("cng-datasets rollup --dataset-url s3://b/flood/zones --hex-name hex "
                "--resolution 6,8 --group-column FLD_ZONE --where 'STATUS <> '\"'\"'Proposed'\"'\"''"
                in cmd)
        assert "--union All=TRUE" in cmd and cmd.rstrip().endswith("--index ${JOB_COMPLETION_INDEX}")
        script = yaml.safe_load(files["workflow.yaml"].read_text())["spec"]["template"]["spec"][
            "containers"][0]["args"][0]
        assert script.index("wait_job flood-zones-repartition") < script.index(
            "wait_job flood-zones-rollup") < script.index("wait_job flood-zones-checksums")
        assert "flood-zones-rollup.yaml" in yaml.safe_load(files["configmap.yaml"].read_text())["data"]
        checks = yaml.safe_load(files["flood-zones-checksums.yaml"].read_text())
        checks_cmd = checks["spec"]["template"]["spec"]["containers"][0]["command"][2]
        assert "s3://b/flood/zones/rollup-h6/" in checks_cmd
        assert "s3://b/flood/zones/rollup-h8/" in checks_cmd

    @pytest.mark.timeout(30)
    def test_no_rollup_leaves_no_step(self, tmp_path, monkeypatch):
        self._vector(tmp_path, monkeypatch, rollup=self.ROLLUP)
        files = self._vector(tmp_path, monkeypatch)
        assert "flood-zones-rollup.yaml" not in files
        assert "rollup" not in files["workflow.yaml"].read_text()

    @pytest.mark.timeout(30)
    def test_raster_rollup_beside_its_hex(self, tmp_path, monkeypatch):
        import cng_datasets.raster.cog as cog
        import cng_datasets.k8s.workflows as wf
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
        wf.generate_raster_workflow(dataset_name="ras", source_urls="https://e.com/x.tif",
                                    bucket="b", output_dir=str(tmp_path), h0_subset=[50],
                                    chunk_resolution=1,
                                    rollup=dict(resolutions=[6], value_column="value"))
        cmd = yaml.safe_load((tmp_path / "ras-rollup.yaml").read_text())["spec"]["template"][
            "spec"]["containers"][0]["command"][2]
        assert "--value-column value" in cmd and "--hex-name hex" in cmd
        script = (tmp_path / "workflow.yaml").read_text()
        assert script.index("wait_job ras-merge") < script.index("wait_job ras-rollup") \
            < script.index("wait_job ras-checksums")

    @pytest.mark.timeout(30)
    def test_raster_years_refused(self, tmp_path, monkeypatch):
        import cng_datasets.raster.cog as cog
        import cng_datasets.k8s.workflows as wf
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
        with pytest.raises(ValueError, match="--years"):
            wf.generate_raster_workflow(dataset_name="ras", source_urls="https://e.com/x_{year}.tif",
                                        bucket="b", output_dir=str(tmp_path), h0_subset=[50],
                                        years="2020-2021", rollup=dict(resolutions=[6]))

    @pytest.mark.timeout(30)
    def test_cli_flags_reach_the_job(self, tmp_path, monkeypatch):
        import cng_datasets.k8s.workflows as wf
        from cng_datasets.cli import main
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        argv = ["cng-datasets", "workflow", "--dataset", "wdpa", "--source-url",
                "https://s3-west.nrp-nautilus.io/b/x.gpkg", "--bucket", "b",
                "--h3-resolution", "9", "--output-dir", str(tmp_path),
                "--rollup-resolution", "6", "--rollup-union", "All=TRUE",
                "--rollup-cover-combine", "sum", "--rollup-memory", "4Gi"]
        with patch.object(sys, "argv", argv):
            main()
        job = yaml.safe_load((tmp_path / "wdpa-rollup.yaml").read_text())
        c = job["spec"]["template"]["spec"]["containers"][0]
        assert "--cover-combine sum" in c["command"][2] and "--union All=TRUE" in c["command"][2]
        assert c["resources"]["limits"]["memory"] == "4Gi"

    @pytest.mark.timeout(30)
    def test_armada_conversion_writes_the_index(self, tmp_path, monkeypatch):
        self._vector(tmp_path, monkeypatch, rollup=self.ROLLUP, backend="armada")
        spec = yaml.safe_load((tmp_path / "armada-flood-zones-rollup.yaml").read_text())
        assert len(spec["jobs"]) == 122
        assert spec["jobs"][5]["podSpec"]["containers"][0]["command"][2].rstrip().endswith("--index 5")
