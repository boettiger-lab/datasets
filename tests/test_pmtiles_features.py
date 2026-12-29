"""Counting PMTiles features against the GeoParquet (#416).

The archive tests build real tiles with tippecanoe and are skipped where it
is not installed (it is in the project image, where CI runs).
"""

import json
import shutil
import subprocess
from pathlib import Path

import duckdb
import pytest
import yaml

from cng_datasets.k8s import generate_dataset_workflow
from cng_datasets.vector.pmtiles_features import (
    check_features,
    pmtiles_feature_ids,
    tile_feature_ids,
    zoom_tile_range,
)

needs_tippecanoe = pytest.mark.skipif(
    not (shutil.which("tippecanoe") and shutil.which("tippecanoe-decode")),
    reason="tippecanoe is in the project image, not installed here")


def test_zoom_tile_ranges_follow_pmtiles_ids():
    assert zoom_tile_range(0) == (0, 1)
    assert zoom_tile_range(1) == (1, 5)
    assert zoom_tile_range(2) == (5, 21)


# --- Minimal MVT encoder, to test the decoder without tippecanoe ----------------

def _varint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def _field(num, wire, payload):
    key = _varint((num << 3) | wire)
    if wire == 0:
        return key + _varint(payload)
    return key + _varint(len(payload)) + payload


def _value(kind, v):
    if kind == "uint":
        return _field(5, 0, v)
    if kind == "sint":
        return _field(6, 0, (v << 1) ^ (v >> 63))
    if kind == "str":
        return _field(1, 2, v.encode())


def _layer(name, keys, values, features):
    body = _field(15, 0, 2) + _field(1, 2, name.encode())
    for tags in features:
        packed = b"".join(_varint(t) for t in tags)
        body += _field(2, 2, _field(2, 2, packed) + _field(3, 0, 1) + _field(4, 2, _varint(9) + _varint(2) + _varint(2)))
    for k in keys:
        body += _field(3, 2, k.encode())
    for kind, v in values:
        body += _field(4, 2, _value(kind, v))
    body += _field(5, 0, 4096)
    return _field(3, 2, body)


class TestDecoder:
    def test_reads_ids_of_every_integer_encoding(self):
        tile = _layer("a", ["name", "_cng_fid"],
                      [("str", "x"), ("uint", 7), ("sint", 9), ("str", "11")],
                      [[0, 0, 1, 1], [1, 2, 0, 0], [1, 3]])
        assert tile_feature_ids(tile) == [7, 9, 11]

    def test_a_layer_without_the_id_is_skipped(self):
        tile = _layer("a", ["name"], [("str", "x")], [[0, 0]]) + \
            _layer("b", ["_cng_fid"], [("uint", 3)], [[0, 0]])
        assert tile_feature_ids(tile) == [3]
        assert tile_feature_ids(tile, layer="a") == []


# --- Real archives --------------------------------------------------------------

def _fixture(tmp_path, drop_ids=()):
    """A GeoParquet of 200 points, 20 large squares and one 1 m2 sliver, and
    PMTiles of it without the features in *drop_ids*."""
    feats = []
    for i in range(200):
        feats.append((i, f"POINT ({-122.3 + (i % 20) * 0.01} {37.8 + (i // 20) * 0.01})"))
    for j in range(20):
        x, y = -122.0 + j * 0.01, 37.6
        feats.append((200 + j, f"POLYGON (({x} {y}, {x + 0.005} {y}, {x + 0.005} {y + 0.005}, "
                               f"{x} {y + 0.005}, {x} {y}))"))
    # ~1 m2: 1e-5 degrees of longitude by 1e-5 degrees of latitude is ~0.9 x 1.1 m.
    feats.append((999, "POLYGON ((-121.5 37.5, -121.49999 37.5, -121.49999 37.50001, "
                       "-121.5 37.50001, -121.5 37.5))"))
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute("CREATE TABLE t (_cng_fid BIGINT, wkt VARCHAR)")
    con.executemany("INSERT INTO t VALUES (?, ?)", feats)
    parquet = tmp_path / "d.parquet"
    con.execute(f"COPY (SELECT _cng_fid, ST_GeomFromText(wkt) AS geom FROM t) TO '{parquet}' (FORMAT PARQUET)")
    src = tmp_path / "d.geojsonl"
    rows = con.execute("SELECT _cng_fid, ST_AsGeoJSON(ST_GeomFromText(wkt)) FROM t").fetchall()
    with open(src, "w") as f:
        for fid, geom in rows:
            if fid not in drop_ids:
                f.write(json.dumps({"type": "Feature", "properties": {"_cng_fid": fid},
                                    "geometry": json.loads(geom)}) + "\n")
    pm = tmp_path / "d.pmtiles"
    subprocess.run(["tippecanoe", "-q", "-o", str(pm), "-l", "d", "-r1", "--no-feature-limit",
                    "--no-tile-size-limit", "--no-tiny-polygon-reduction", "-Z", "4", "-z", "14",
                    "--force", str(src)], check=True)
    return pm, parquet


@needs_tippecanoe
class TestArchive:
    def test_ids_match_tippecanoe_decode(self, tmp_path):
        pm, _ = _fixture(tmp_path)
        out = subprocess.run(["tippecanoe-decode", "-Z", "12", "-z", "12", str(pm)],
                             capture_output=True, text=True, check=True).stdout
        expected = {f["properties"]["_cng_fid"] for t in json.loads(out)["features"]
                    for layer in t["features"] for f in layer["features"]}
        for workers in (1, 3):
            assert set(pmtiles_feature_ids(str(pm), 12, workers=workers).tolist()) == expected

    def test_a_complete_archive_passes(self, tmp_path):
        pm, parquet = _fixture(tmp_path)
        report = check_features(str(pm), str(parquet), [4], enforce=[14], workers=2)
        # The 1 m2 sliver may or may not survive the z14 grid; nothing else is missing.
        assert report[14]["failing"] == 0 and report[14]["missing"] <= 1
        assert report[14]["rows"] == 221
        assert report[4]["rows"] == 221

    def test_a_missing_sliver_is_logged_not_failed(self, tmp_path, capsys):
        pm, parquet = _fixture(tmp_path, drop_ids={999})
        report = check_features(str(pm), str(parquet), [], enforce=[14], workers=1)
        assert report[14] == {"rows": 221, "found": 220, "missing": 1, "failing": 0}
        assert "missing _cng_fid 999: POLYGON" in capsys.readouterr().out

    @pytest.mark.parametrize("dropped", [5, 205])     # a point, a large polygon
    def test_a_missing_feature_fails_an_enforced_zoom(self, tmp_path, dropped):
        pm, parquet = _fixture(tmp_path, drop_ids={dropped})
        with pytest.raises(SystemExit, match="z14"):
            check_features(str(pm), str(parquet), [], enforce=[14], workers=1)
        # Reported only, the same archive passes.
        assert check_features(str(pm), str(parquet), [14], workers=1)[14]["failing"] == 1

    def test_the_cli_exits_non_zero(self, tmp_path):
        pm, parquet = _fixture(tmp_path, drop_ids={205})
        r = subprocess.run(["cng-datasets", "pmtiles-features", str(pm), "--parquet", str(parquet),
                            "--enforce-zoom", "14", "--workers", "1"], capture_output=True, text=True)
        assert r.returncode != 0 and "z14" in r.stderr
        r = subprocess.run(["cng-datasets", "pmtiles-features", str(pm), "--parquet", str(parquet),
                            "--enforce-zoom", "14", "--min-area-m2", "1e9", "--workers", "1"],
                           capture_output=True, text=True)
        assert r.returncode == 0, r.stderr


# --- Workflow -------------------------------------------------------------------

@pytest.fixture
def offline(monkeypatch):
    import cng_datasets.k8s.workflows as wf
    monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
    monkeypatch.setattr(wf, "_detect_geometry_type", lambda *a, **k: "polygon")


def _script(path: Path) -> str:
    job = yaml.safe_load(path.read_text())
    return job["spec"]["template"]["spec"]["containers"][0]["command"][-1]


def _generate(tmp_path, **kwargs):
    generate_dataset_workflow(dataset_name="parcels/ca", source_url="https://example.com/x.gpkg",
                              bucket="b", output_dir=str(tmp_path), h3_resolution=10,
                              chunk_size=1000, **kwargs)


@pytest.mark.usefixtures("offline")
class TestWorkflow:
    def test_off_by_default_for_a_dropping_build(self, tmp_path):
        _generate(tmp_path)
        assert "pmtiles-features" not in _script(tmp_path / "parcels-ca-pmtiles.yaml")

    def test_enforced_by_default_for_a_lossless_chunked_build(self, tmp_path):
        _generate(tmp_path, pmtiles_chunks=4, pmtiles_min_zoom=13, pmtiles_max_zoom=16,
                  pmtiles_no_drop=True)
        merge = _script(tmp_path / "parcels-ca-pmtiles-merge.yaml")
        line = next(ln for ln in merge.splitlines() if ln.startswith("cng-datasets pmtiles-features"))
        assert "--parquet s3://b/parcels/ca.parquet" in line
        assert "--zoom 13 --zoom 16 --enforce-zoom 16" in line
        # Checked before the archive is uploaded.
        assert merge.index("pmtiles-features") < merge.index("rclone copy /tmp/$DATASET.pmtiles")

    def test_single_pod_report_with_a_threshold(self, tmp_path):
        _generate(tmp_path, pmtiles_feature_check="report", pmtiles_min_area_m2=2.5)
        s = _script(tmp_path / "parcels-ca-pmtiles.yaml")
        line = next(ln for ln in s.splitlines() if ln.startswith("cng-datasets pmtiles-features"))
        assert "--zoom 0 --zoom 13 --min-area-m2 2.5" in line and "--enforce-zoom" not in line
        assert s.index("pmtiles-features") < s.index("rclone copy")

    def test_can_be_turned_off(self, tmp_path):
        _generate(tmp_path, pmtiles_no_drop=True, pmtiles_feature_check="off")
        assert "pmtiles-features" not in _script(tmp_path / "parcels-ca-pmtiles.yaml")

    def test_threshold_without_a_check_is_refused(self, tmp_path):
        with pytest.raises(ValueError, match="min-area"):
            _generate(tmp_path, pmtiles_min_area_m2=5)
