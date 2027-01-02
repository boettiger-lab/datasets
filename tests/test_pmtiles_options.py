"""PMTiles zoom range, tile attributes and lossless high zooms (#383).

Dense parcels with ~185 attributes lost features at max zoom: the drop flags
thinned tiles to fit 500 KB. These options build a lossless high-zoom-only
tileset: a max and min zoom, an attribute selection, a no-drop mode, and no
overview when nothing lies below the split zoom.
"""

import json
import math
import random
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from hexbuild.k8s import generate_dataset_workflow

needs_tippecanoe = pytest.mark.skipif(
    not (shutil.which("tippecanoe") and shutil.which("tippecanoe-decode")),
    reason="tippecanoe is in the project image, not installed here")


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    import hexbuild.k8s.workflows as wf
    monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
    monkeypatch.setattr(wf, "_detect_geometry_type", lambda *a, **k: "polygon")


def _generate(tmp_path, **kwargs):
    generate_dataset_workflow(dataset_name="parcels/ca", source_url="https://example.com/x.gpkg",
                              bucket="b", output_dir=str(tmp_path), h3_resolution=10,
                              chunk_size=1000, **kwargs)
    return {p.name: p for p in tmp_path.glob("*.yaml")}


def _script(path: Path) -> str:
    job = yaml.safe_load(path.read_text())
    return job["spec"]["template"]["spec"]["containers"][0]["command"][-1]


def _line(script: str, start: str) -> str:
    return next(ln for ln in script.splitlines() if ln.lstrip("| ").startswith(start))


class TestSinglePod:
    def test_defaults_are_unchanged(self, tmp_path):
        s = _script(_generate(tmp_path)["parcels-ca-pmtiles.yaml"])
        tip = _line(s, "tippecanoe ")
        assert "$DROP_FLAGS" in tip and "-Z 0 -z 13" in tip
        assert "-select" not in _line(s, "ogr2ogr ")

    def test_zoom_range_columns_and_no_drop(self, tmp_path):
        s = _script(_generate(tmp_path, pmtiles_max_zoom=16, pmtiles_min_zoom=12,
                              pmtiles_columns=["apn", "owner name"],
                              pmtiles_no_drop=True)["parcels-ca-pmtiles.yaml"])
        tip = _line(s, "tippecanoe ")
        assert "-Z 12 -z 16" in tip
        assert "--no-feature-limit --no-tile-size-limit --no-tiny-polygon-reduction" in tip
        assert "DROP_FLAGS" not in s
        assert "-select '_cng_fid,apn,owner name'" in _line(s, "ogr2ogr ")

    def test_the_feature_id_is_not_repeated(self, tmp_path):
        s = _script(_generate(tmp_path, pmtiles_columns=["apn", "_cng_fid"])["parcels-ca-pmtiles.yaml"])
        assert "-select apn,_cng_fid" in _line(s, "ogr2ogr ")

    @pytest.mark.parametrize("kwargs", [dict(pmtiles_min_zoom=14), dict(pmtiles_min_zoom=-1)])
    def test_bad_zooms_are_refused(self, tmp_path, kwargs):
        with pytest.raises(ValueError, match="min-zoom"):
            _generate(tmp_path, **kwargs)


class TestChunked:
    def test_no_drop_applies_to_the_parts_only(self, tmp_path):
        files = _generate(tmp_path, pmtiles_chunks=4, pmtiles_max_zoom=16,
                          pmtiles_columns=["apn"], pmtiles_no_drop=True)
        parts = _script(files["parcels-ca-pmtiles-parts.yaml"])
        assert "--no-tile-size-limit" in _line(parts, "tippecanoe ")
        assert "-Z 7 -z 16" in _line(parts, "tippecanoe ")
        assert "-select _cng_fid,apn" in _line(parts, "ogr2ogr ")
        overview = _script(files["parcels-ca-pmtiles-overview.yaml"])
        tip = _line(overview, "tippecanoe ")
        assert "$DROP_FLAGS" in tip and "-Z 0 -z 6" in tip
        assert "-select _cng_fid,apn" in _line(overview, "ogr2ogr ")
        assert "Tiles over 500 KB are expected" in _script(files["parcels-ca-pmtiles-merge.yaml"])

    def test_min_zoom_at_the_split_leaves_out_the_overview(self, tmp_path):
        _generate(tmp_path, pmtiles_chunks=4)
        files = _generate(tmp_path, pmtiles_chunks=4, pmtiles_min_zoom=12,
                          pmtiles_split_zoom=12, pmtiles_max_zoom=16)
        assert "parcels-ca-pmtiles-overview.yaml" not in files     # stale one removed
        merge = _script(files["parcels-ca-pmtiles-merge.yaml"])
        assert "overview.pmtiles" not in merge and "missing overview" not in merge
        assert "of 4 PMTiles inputs missing" in merge
        assert "tile-join -pk --force -o /tmp/$DATASET.pmtiles $PARTS" in merge
        orch = (tmp_path / "workflow.yaml").read_text()
        assert "pmtiles-overview" not in orch
        assert "pmtiles-overview" not in (tmp_path / "configmap.yaml").read_text()

    def test_default_split_follows_the_min_zoom(self, tmp_path):
        files = _generate(tmp_path, pmtiles_chunks=4, pmtiles_min_zoom=12, pmtiles_max_zoom=16)
        assert "parcels-ca-pmtiles-overview.yaml" not in files
        assert "-Z 12 -z 16" in _line(_script(files["parcels-ca-pmtiles-parts.yaml"]), "tippecanoe ")

    def test_overview_starts_at_the_min_zoom(self, tmp_path):
        files = _generate(tmp_path, pmtiles_chunks=4, pmtiles_min_zoom=3)
        assert "-Z 3 -z 6" in _line(_script(files["parcels-ca-pmtiles-overview.yaml"]), "tippecanoe ")

    def test_split_below_the_min_zoom_is_refused(self, tmp_path):
        with pytest.raises(ValueError, match="split-zoom"):
            _generate(tmp_path, pmtiles_chunks=4, pmtiles_min_zoom=10, pmtiles_split_zoom=8)

    def test_armada_conversion_skips_the_absent_overview(self, tmp_path):
        _generate(tmp_path, pmtiles_chunks=4, pmtiles_min_zoom=12, pmtiles_split_zoom=12,
                  pmtiles_max_zoom=16, backend="armada")
        assert not (tmp_path / "armada-parcels-ca-pmtiles-overview.yaml").exists()
        assert (tmp_path / "armada-parcels-ca-pmtiles-parts.yaml").exists()


def test_cli_flags_reach_the_job(tmp_path):
    import sys
    from unittest.mock import patch
    from hexbuild.cli import main
    argv = ["hexbuild", "workflow", "--dataset", "parcels", "--source-url",
            "https://example.com/x.gpkg", "--bucket", "b", "--h3-resolution", "10",
            "--chunk-size", "1000", "--output-dir", str(tmp_path),
            "--pmtiles-max-zoom", "16", "--pmtiles-min-zoom", "14",
            "--pmtiles-columns", "apn,use", "--pmtiles-no-drop"]
    with patch.object(sys, "argv", argv):
        main()
    s = _script(tmp_path / "parcels-pmtiles.yaml")
    assert "-Z 14 -z 16" in s and "--no-tile-size-limit" in s and "-select _cng_fid,apn,use" in s


@needs_tippecanoe
class TestLossless:
    """A tile far over 500 KB: the drop flags thin it, the no-drop flags keep it whole."""

    def _features_at(self, pmtiles: Path, zoom: int) -> int:
        """Distinct feature ids at *zoom*: a feature in a tile's buffer is
        also in its neighbour, so features are counted by id, not by copy."""
        out = subprocess.run(["tippecanoe-decode", "-Z", str(zoom), "-z", str(zoom), str(pmtiles)],
                             capture_output=True, text=True, check=True).stdout
        doc = json.loads(out)
        return len({f["properties"]["_cng_fid"] for tile in doc["features"]
                    for layer in tile["features"] for f in layer["features"]})

    def test_no_drop_keeps_every_feature(self, tmp_path):
        src = tmp_path / "dense.geojsonl"
        # Random attributes do not compress, so the one tile is far past 500 KB.
        rng = random.Random(383)
        with open(src, "w") as f:
            for i in range(20_000):
                f.write(json.dumps({
                    "type": "Feature",
                    "properties": {"_cng_fid": i, "note": rng.randbytes(120).hex()},
                    "geometry": {"type": "Point",
                                 "coordinates": [-122.27 + (i % 141) * 1e-5, 37.87 + (i // 141) * 1e-5]},
                }) + "\n")
        from hexbuild.k8s.workflows import _TIPPECANOE_NO_DROP_FLAGS
        from hexbuild.vector.pmtiles_chunks import DROP_DENSEST
        counts = {}
        for name, flags in (("drop", DROP_DENSEST), ("nodrop", _TIPPECANOE_NO_DROP_FLAGS)):
            out = tmp_path / f"{name}.pmtiles"
            subprocess.run(["tippecanoe", "-q", "-o", str(out), "-l", "d", "-r1", *flags.split(),
                            "-Z", "10", "-z", "10", "--force", str(src)], check=True)
            counts[name] = self._features_at(out, 10)
        assert counts["nodrop"] == 20_000
        assert counts["drop"] < 20_000


def _square(x, y, r):
    return [[[x - r, y - r], [x + r, y - r], [x + r, y + r], [x - r, y + r], [x - r, y - r]]]


@needs_tippecanoe
@pytest.mark.timeout(180)
class TestDropFlags:
    """Which features a full tile loses, chosen from the polygons' sizes (#452)."""

    def _tile(self, tmp_path, polygons, zoom, rng, note_bytes):
        """(flags chosen, {flags: ids kept at *zoom*}) for a layer of polygons."""
        from hexbuild.vector.h3_tiling import setup_duckdb_connection
        from hexbuild.vector.pmtiles_chunks import DROP_DENSEST, DROP_SMALLEST, drop_flags
        src = tmp_path / "in.geojsonl"
        with open(src, "w") as f:
            for i, rings in enumerate(polygons):
                f.write(json.dumps({"type": "Feature",
                                    "properties": {"_cng_fid": i, "note": rng.randbytes(note_bytes).hex()},
                                    "geometry": {"type": "Polygon", "coordinates": rings}}) + "\n")
        parquet = tmp_path / "in.parquet"
        setup_duckdb_connection().execute(
            f"COPY (SELECT geometry FROM"
            f" read_json('{src}', format='newline_delimited')) TO '{parquet}' (FORMAT PARQUET)")
        kept = {}
        for flags in (DROP_DENSEST, DROP_SMALLEST):
            out = tmp_path / "out.pmtiles"
            z = str(zoom)
            subprocess.run(["tippecanoe", "-q", "-o", str(out), "-l", "d", "-r1", *flags.split(),
                            "-Z", z, "-z", z, "--force", str(src)], check=True)
            doc = json.loads(subprocess.run(["tippecanoe-decode", "-Z", z, "-z", z, str(out)],
                                            capture_output=True, text=True, check=True).stdout)
            kept[flags] = {f["properties"]["_cng_fid"] for tile in doc["features"]
                           for layer in tile["features"] for f in layer["features"]}
        return drop_flags(str(parquet)), kept

    def test_large_polygons_outlast_a_dense_cluster_elsewhere(self, tmp_path):
        from hexbuild.vector.pmtiles_chunks import DROP_DENSEST, DROP_SMALLEST
        rng = random.Random(452)

        def blob(x, y, r, n):
            ring = [[x + r * (1 + .1 * rng.random()) * math.cos(2 * math.pi * i / n),
                     y + r * (1 + .1 * rng.random()) * math.sin(2 * math.pi * i / n)] for i in range(n)]
            return [ring + ring[:1]]
        large = [blob(-66 + 5 * a, -18 + 5 * b, 2, 400) for a in range(4) for b in range(3)]
        beside = [blob(rng.uniform(-68, -49), rng.uniform(-20, -6), .003, 6) for _ in range(6_000)]
        # With a cluster of 100,000 the old flags still kept the large ones.
        cluster = [blob(75 + 5 * rng.random(), 15 + 5 * rng.random(), .003, 6) for _ in range(200_000)]
        flags, kept = self._tile(tmp_path, large + beside + cluster, 6, rng, 40)
        assert flags == DROP_SMALLEST
        assert kept[flags] >= set(range(len(large)))
        assert not kept[DROP_DENSEST] & set(range(len(large)))      # the old flags lose them all

    def test_a_grid_is_thinned_evenly(self, tmp_path):
        from hexbuild.vector.pmtiles_chunks import DROP_DENSEST, DROP_SMALLEST
        grid = [_square(-100 + .1 * i, 5 + .1 * j, .05) for i in range(300) for j in range(200)]
        flags, kept = self._tile(tmp_path, grid, 4, random.Random(452), 60)
        assert flags == DROP_DENSEST

        def regions(ids):
            return {(i // 200 // 20, i % 200 // 20) for i in ids}   # 2-degree blocks
        assert len(kept[flags]) < len(grid)                         # the limit did apply
        assert regions(kept[flags]) == regions(range(len(grid)))
        assert len(regions(kept[DROP_SMALLEST])) < len(regions(range(len(grid)))) / 2


def test_layers_without_polygons_drop_the_densest(tmp_path, capfd):
    """Only the flags reach stdout, which the pod reads into $DROP_FLAGS."""
    import sys
    from unittest.mock import patch
    from hexbuild.cli import main
    from hexbuild.vector.h3_tiling import setup_duckdb_connection
    from hexbuild.vector.pmtiles_chunks import DROP_DENSEST
    parquet = tmp_path / "lines.parquet"
    setup_duckdb_connection().execute(
        f"COPY (SELECT CASE WHEN i % 2 = 0 THEN ST_Point(i, 0) ELSE ST_MakeLine(ST_Point(i, 0), ST_Point(i, i)) END"
        f" AS geometry FROM range(50) t(i)) TO '{parquet}' (FORMAT PARQUET)")
    with patch.object(sys, "argv", ["hexbuild", "pmtiles-drop-flags", str(parquet)]):
        main()
    assert capfd.readouterr().out.strip() == DROP_DENSEST


def test_each_pod_chooses_from_what_it_tiles(tmp_path):
    single = _script(_generate(tmp_path / "s")["parcels-ca-pmtiles.yaml"])
    assert "DROP_FLAGS=$(hexbuild pmtiles-drop-flags s3://b/parcels/ca.parquet)\n" in single
    files = _generate(tmp_path / "c", pmtiles_chunks=4)
    part = _script(files["parcels-ca-pmtiles-parts.yaml"])
    assert part.index("pmtiles-drop-flags /tmp/$PART.parquet") < part.index("rm /tmp/$PART.parquet")
    assert "pmtiles-drop-flags /tmp/overview.parquet" in _script(files["parcels-ca-pmtiles-overview.yaml"])
