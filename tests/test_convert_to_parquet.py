"""Unit tests for convert_to_parquet with GeoParquet validation."""

import json
import pytest
import tempfile
import os
from pathlib import Path
from unittest.mock import patch
import duckdb
from hexbuild.vector.convert_to_parquet import (
    convert_to_parquet,
    build_read_reproject_query,
    write_with_duckdb,
    DEFAULT_ROW_GROUP_BYTES,
    find_vector_sources,
    download_and_extract,
    to_gdal_readable,
    _localize_gdb,
    is_csv_file,
    _resolve_latlon_columns,
    string_columns_from_describe,
    trim_replace_clause,
    get_string_columns,
    detect_crs,
    parquet_type_crs,
    same_crs,
    FeatureCountMismatch,
)


class TestToGdalReadable:
    """s3:// and http(s):// sources must be rewritten so ST_Read (GDAL) can open
    them; GDAL cannot open a bare s3:// path without /vsis3 config (#153)."""

    @pytest.fixture(autouse=True)
    def _no_job_s3_settings(self, monkeypatch):
        # Without a job's S3 settings, s3:// reads over NRP's public endpoint (#373).
        for name in ("AWS_S3_ENDPOINT", "AWS_PUBLIC_ENDPOINT", "AWS_ACCESS_KEY_ID"):
            monkeypatch.delenv(name, raising=False)

    def test_s3_rewritten_to_vsicurl_public_endpoint(self):
        assert to_gdal_readable(
            "s3://public-cdfw/raw/fish-passage-pad.geojson"
        ) == "/vsicurl/https://s3-west.nrp-nautilus.io/public-cdfw/raw/fish-passage-pad.geojson"

    def test_http_wrapped_in_vsicurl(self):
        assert to_gdal_readable(
            "https://example.org/data.gpkg"
        ) == "/vsicurl/https://example.org/data.gpkg"

    def test_vsi_paths_pass_through(self):
        vsi = "/vsicurl/https://example.org/data.gpkg"
        assert to_gdal_readable(vsi) == vsi
        assert to_gdal_readable("/vsis3/bucket/key.shp") == "/vsis3/bucket/key.shp"

    def test_local_paths_pass_through(self):
        assert to_gdal_readable("/tmp/local.geojson") == "/tmp/local.geojson"
        assert to_gdal_readable("data.shp") == "data.shp"


class TestLocalizeGdb:
    """A remote File Geodatabase (.gdb) is a directory GDAL cannot open over
    s3://, so it must be localized via rclone before ST_Read (#152)."""

    def test_non_gdb_passes_through(self):
        assert _localize_gdb("s3://bucket/x.geojson") == ("s3://bucket/x.geojson", None)
        assert _localize_gdb("https://ex.org/x.gpkg") == ("https://ex.org/x.gpkg", None)

    def test_local_gdb_passes_through(self):
        assert _localize_gdb("/data/x.gdb") == ("/data/x.gdb", None)

    def test_remote_gdb_localized_via_rclone_nrp_remote(self):
        """s3:// .gdb is rclone-copied into <tmp>/<name>.gdb using the nrp: remote."""
        captured = {}

        def fake_run(cmd, check=False, **kw):
            captured["cmd"] = cmd
            os.makedirs(cmd[-1], exist_ok=True)  # simulate rclone creating the dir
            open(os.path.join(cmd[-1], "gdb"), "w").close()

        with patch("hexbuild.vector.convert_to_parquet.shutil.which",
                   return_value="/usr/bin/rclone"), \
             patch("hexbuild.vector.convert_to_parquet.subprocess.run",
                   side_effect=fake_run):
            local, tmp_dir = _localize_gdb(
                "s3://public-wui/raw/US_WUI_block_1990_2020_change_v4.gdb"
            )

        try:
            assert tmp_dir is not None
            # rclone copies contents INTO the dest, so dest must be the .gdb subdir.
            assert local == os.path.join(tmp_dir, "US_WUI_block_1990_2020_change_v4.gdb")
            cmd = captured["cmd"]
            assert cmd[0] == "rclone" and cmd[1] == "copy"
            assert "nrp:public-wui/raw/US_WUI_block_1990_2020_change_v4.gdb" in cmd
            assert cmd[-1] == local
        finally:
            if tmp_dir and os.path.exists(tmp_dir):
                import shutil as _sh
                _sh.rmtree(tmp_dir, ignore_errors=True)

    @staticmethod
    def _localize(url, objects=True):
        """Run _localize_gdb with a stand-in rclone; return (rclone source, local, tmp)."""
        captured = {}

        def fake_run(cmd, check=False, **kw):
            captured["src"] = cmd[-2]
            os.makedirs(cmd[-1], exist_ok=True)
            if objects:
                open(os.path.join(cmd[-1], "gdb"), "w").close()

        with patch("hexbuild.vector.convert_to_parquet.shutil.which",
                   return_value="/usr/bin/rclone"), \
             patch("hexbuild.vector.convert_to_parquet.subprocess.run",
                   side_effect=fake_run):
            local, tmp_dir = _localize_gdb(url)
        import shutil as _sh
        _sh.rmtree(tmp_dir, ignore_errors=True)
        return captured["src"], local, tmp_dir

    @pytest.mark.parametrize("url, env", [
        # The public address `hexbuild workflow` writes for a source (#389)
        ("https://s3-west.nrp-nautilus.io/public-tpl/raw/ds672.gdb", {}),
        ("https://store.example.org/public-tpl/raw/ds672.gdb/",
         {"AWS_PUBLIC_ENDPOINT": "store.example.org"}),
        ("http://rook-ceph-rgw-nautiluss3.rook/public-tpl/raw/ds672.gdb",
         {"AWS_S3_ENDPOINT": "rook-ceph-rgw-nautiluss3.rook"}),
    ])
    def test_https_gdb_on_the_store_is_copied_as_s3(self, monkeypatch, url, env):
        for name in ("AWS_PUBLIC_ENDPOINT", "AWS_S3_ENDPOINT", "CNG_RCLONE_REMOTE"):
            monkeypatch.delenv(name, raising=False)
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        src, local, _ = self._localize(url)
        assert src == "nrp:public-tpl/raw/ds672.gdb"
        assert local.endswith("/ds672.gdb")

    def test_https_gdb_elsewhere_is_refused_with_advice(self, monkeypatch):
        monkeypatch.delenv("AWS_PUBLIC_ENDPOINT", raising=False)
        monkeypatch.delenv("AWS_S3_ENDPOINT", raising=False)
        with patch("hexbuild.vector.convert_to_parquet.shutil.which",
                   return_value="/usr/bin/rclone"):
            with pytest.raises(ValueError, match="s3://<bucket>/<path>.gdb"):
                _localize_gdb("https://example.org/data/x.gdb")

    def test_a_path_with_no_objects_says_so(self):
        """rclone copies nothing, and exits 0, for a path that holds no objects."""
        with pytest.raises(RuntimeError, match="No File Geodatabase at .*rclone found no objects"):
            self._localize("s3://public-tpl/raw/gone.gdb", objects=False)

    def test_remote_gdb_without_rclone_raises(self):
        with patch("hexbuild.vector.convert_to_parquet.shutil.which",
                   return_value=None):
            with pytest.raises(RuntimeError, match="rclone not found"):
                _localize_gdb("s3://bucket/x.gdb")


class TestGeometryColumnName:
    """The geometry column keeps the name the source gives it (#375). DuckDB 2.0
    types it GEOMETRY('<crs>'), which an exact type match missed, so any name
    other than geom, geometry or shape failed the conversion."""

    GEOJSON = ('{"type":"FeatureCollection","features":[{"type":"Feature",'
               '"properties":{"name":"a"},"geometry":{"type":"Polygon","coordinates":'
               '[[[-120,38],[-119.99,38],[-119.99,38.01],[-120,38.01],[-120,38]]]}}]}')

    def _source(self, tmp_path, driver, name, ext):
        import subprocess
        src = tmp_path / "one.geojson"
        src.write_text(self.GEOJSON)
        out = tmp_path / f"{name}.{ext}"
        subprocess.run(["ogr2ogr", "-f", driver, str(out), str(src), "-nln", "parcels",
                        "-lco", f"GEOMETRY_NAME={name}"], check=True)
        return str(out)

    @pytest.mark.parametrize("driver, ext, name", [
        ("OpenFileGDB", "gdb", "wkb_geometry"),   # the issue: GDB, linearized to GPKG
        ("OpenFileGDB", "gdb", "geom"),
        ("GPKG", "gpkg", "the_geom"),
    ])
    def test_converts_with_the_sources_geometry_name(self, tmp_path, driver, ext, name):
        src = self._source(tmp_path, driver, name, ext)
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(src, out, layer="parcels", progress=False)
        con = duckdb.connect()
        con.execute("LOAD spatial")
        cols = dict((r[0], r[1]) for r in con.execute(f"DESCRIBE FROM '{out}'").fetchall())
        rows = con.execute(f'SELECT name, ST_Area("{name}") FROM \'{out}\'').fetchall()
        con.close()
        assert cols[name].upper().startswith("GEOMETRY")
        assert rows[0][0] == "a" and rows[0][1] == pytest.approx(1e-4, rel=1e-3)

    def test_detects_a_crs_typed_geometry_column(self, tmp_path):
        from hexbuild.vector.convert_to_parquet import get_geometry_column
        src = self._source(tmp_path, "GPKG", "the_geom", "gpkg")
        assert get_geometry_column(src, layer="parcels") == ("the_geom", False)


class TestReprojectQueryAxisOrder:
    """Axis-order handling in the read/reproject query (regression for #128).

    DuckDB's ST_Transform honours each CRS's authority axis order by default
    (EPSG:4326 is latitude-first), while GeoParquet always stores (lon, lat).
    The query passes always_xy := true so ST_Transform reads and writes (lon, lat)
    for every CRS, which removes the need for ST_FlipCoordinates and fixes the
    lat/lon swap that the old numeric is_geographic_crs() heuristic produced for
    geographic compound CRSs such as EPSG:5498 ("NAD83 + NAVD88 height").
    """

    @pytest.mark.parametrize("source_crs", [
        "EPSG:5498",   # NAD83 + NAVD88 height — compound geographic, code >= 5000 (#128)
        "EPSG:4269",   # NAD83 (Census TIGER), latitude-first geographic
        "OGC:CRS84",   # WGS84 longitude-first geographic
        "EPSG:4979",   # WGS84 geographic 3D
        "EPSG:3310",   # CA Albers, projected
    ])
    def test_reproject_uses_always_xy_and_never_flips(self, source_crs):
        sql = build_read_reproject_query(
            "dummy.gdb", source_crs=source_crs, target_crs="EPSG:4326", geom_col="geom"
        )
        assert "always_xy := true" in sql, "ST_Transform must force (lon, lat) axis order"
        assert "ST_FlipCoordinates" not in sql, (
            "No coordinate flip should be emitted; always_xy already yields (lon, lat)"
        )

    def test_no_reprojection_when_source_equals_target(self):
        sql = build_read_reproject_query(
            "dummy.gpkg", source_crs="EPSG:4326", target_crs="EPSG:4326", geom_col="geom"
        )
        assert "ST_Transform" not in sql

    def test_make_valid_always_present(self):
        """ST_MakeValid must wrap the geometry expression in every code path (#122)."""
        for source_crs, target_crs in [
            ("EPSG:3310", "EPSG:4326"),   # reprojection path
            ("EPSG:4326", "EPSG:4326"),   # no-reprojection path
            (None, "EPSG:4326"),          # no source CRS
        ]:
            sql = build_read_reproject_query(
                "dummy.gpkg", source_crs=source_crs, target_crs=target_crs, geom_col="geom"
            )
            assert "ST_MakeValid" in sql, (
                f"ST_MakeValid missing from query for source_crs={source_crs!r}"
            )

    def test_compound_crs_transform_preserves_lon_lat(self):
        """End-to-end ST_Transform check (no ogr2ogr needed): a point stored as
        (lon, lat) in EPSG:5498 must remain (lon, lat) after transform to EPSG:4326.

        This is the exact #128 scenario isolated to the transform DuckDB runs.
        """
        con = duckdb.connect()
        con.install_extension("spatial")
        con.load_extension("spatial")
        try:
            # Compton Creek-ish point: lon=-118.2, lat=33.9 (stored x=lon, y=lat)
            x, y = con.execute("""
                SELECT ST_X(g), ST_Y(g) FROM (
                    SELECT ST_Transform(ST_Point(-118.2, 33.9),
                                        'EPSG:5498', 'EPSG:4326', always_xy := true) AS g
                )
            """).fetchone()
            assert -119 < x < -117, f"X must be longitude ~-118, got {x:.3f} (lat/lon swapped)"
            assert 33 < y < 35, f"Y must be latitude ~34, got {y:.3f} (lat/lon swapped)"
        finally:
            con.close()

    def test_compound_crs_to_crs84_target_is_valid_and_finite(self):
        """EPSG:5498 -> OGC:CRS84 must yield valid, finite geometry.

        #128 noted that --target-crs OGC:CRS84 produced corrupt geometry (xmax=inf,
        most features invalid). That is the same axis-order root cause: without
        always_xy, ST_Transform read the stored (lon, lat) as 5498's authority
        (lat, lon), feeding an out-of-range "latitude" into PROJ and blowing up to
        infinity. always_xy := true fixes the EPSG:4326 and OGC:CRS84 targets alike.
        """
        con = duckdb.connect()
        con.install_extension("spatial")
        con.load_extension("spatial")
        try:
            wkt = "POLYGON((-118.3 33.8,-118.1 33.8,-118.1 34.0,-118.3 34.0,-118.3 33.8))"
            valid, xmax, ymax = con.execute(f"""
                SELECT ST_IsValid(g), ST_XMax(g), ST_YMax(g) FROM (
                    SELECT ST_Transform(ST_GeomFromText('{wkt}'),
                                        'EPSG:5498', 'OGC:CRS84', always_xy := true) AS g
                )
            """).fetchone()
            assert valid, "transform to OGC:CRS84 produced invalid geometry"
            assert xmax < 0 and xmax > -119, f"xmax {xmax} not a finite CA longitude"
            assert 33 < ymax < 35, f"ymax {ymax} not a finite CA latitude"
        finally:
            con.close()


class TestSimplifyTolerance:
    """Issue #132: --simplify-tolerance simplifies geometry during convert."""

    def test_simplify_wraps_reprojected_geometry(self):
        """When set, ST_SimplifyPreserveTopology is applied AFTER reprojection
        (tolerance in target-CRS units), and inside ST_MakeValid."""
        sql = build_read_reproject_query(
            "dummy.gpkg", source_crs="EPSG:3857", target_crs="EPSG:4326",
            geom_col="geom", simplify_tolerance=0.001,
        )
        assert "ST_SimplifyPreserveTopology" in sql
        # simplify is the outer call (applied after) the reprojection, so its name
        # appears before ST_Transform in the nested expression text.
        assert sql.index("ST_SimplifyPreserveTopology") < sql.index("ST_Transform")
        assert "ST_MakeValid" in sql

    def test_no_simplify_by_default(self):
        for source_crs in ("EPSG:3857", "EPSG:4326", None):
            sql = build_read_reproject_query(
                "dummy.gpkg", source_crs=source_crs, target_crs="EPSG:4326", geom_col="geom"
            )
            assert "ST_SimplifyPreserveTopology" not in sql

    def test_simplify_reduces_vertices_end_to_end(self):
        """A high-vertex polygon is simplified to fewer vertices, keeping a valid
        non-empty geometry and the synthetic _cng_fid."""
        import math
        pts = [f"{0.01*math.cos(t):.6f} {0.01*math.sin(t):.6f}"
               for t in (i / 60 * 2 * math.pi for i in range(60))]
        wkt = "POLYGON((" + ",".join(pts) + "," + pts[0] + "))"
        with tempfile.TemporaryDirectory() as tmpdir:
            con = duckdb.connect(); con.install_extension("spatial"); con.load_extension("spatial")
            src = f"{tmpdir}/src.parquet"
            out = f"{tmpdir}/out.parquet"
            con.execute(f"COPY (SELECT 1 AS id, ST_GeomFromText('{wkt}') AS geom) TO '{src}' (FORMAT PARQUET)")
            n_in = con.execute(f"SELECT ST_NPoints(geom) FROM read_parquet('{src}')").fetchone()[0]

            convert_to_parquet(source_url=src, destination=out, simplify_tolerance=0.005, progress=False)

            n_out, is_valid, is_empty = con.execute(
                f"SELECT ST_NPoints(geom), ST_IsValid(geom), ST_IsEmpty(geom) FROM read_parquet('{out}')"
            ).fetchone()
            cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{out}')").fetchall()]
            con.close()

            assert 0 < n_out < n_in, f"expected simplification, got {n_in} -> {n_out}"
            assert is_valid and not is_empty
            assert "_cng_fid" in cols and "geom" in cols

    def test_no_simplify_preserves_vertices(self):
        """Without the flag, vertex count is unchanged (no accidental simplification)."""
        import math
        pts = [f"{0.01*math.cos(t):.6f} {0.01*math.sin(t):.6f}"
               for t in (i / 40 * 2 * math.pi for i in range(40))]
        wkt = "POLYGON((" + ",".join(pts) + "," + pts[0] + "))"
        with tempfile.TemporaryDirectory() as tmpdir:
            con = duckdb.connect(); con.install_extension("spatial"); con.load_extension("spatial")
            src = f"{tmpdir}/src.parquet"
            out = f"{tmpdir}/out.parquet"
            con.execute(f"COPY (SELECT 1 AS id, ST_GeomFromText('{wkt}') AS geom) TO '{src}' (FORMAT PARQUET)")
            n_in = con.execute(f"SELECT ST_NPoints(geom) FROM read_parquet('{src}')").fetchone()[0]
            convert_to_parquet(source_url=src, destination=out, progress=False)
            n_out = con.execute(f"SELECT ST_NPoints(geom) FROM read_parquet('{out}')").fetchone()[0]
            con.close()
            assert n_out == n_in


class TestTrimStrings:
    """Issue #180: opt-in --trim-strings strips leading/trailing whitespace from
    string attributes, so equality filters like NO_TAKE = 'All' stop silently
    returning zero rows on sources that store 'All ' (WDPA)."""

    def test_string_columns_from_describe_picks_varchar_only(self):
        described = [
            ("NO_TAKE", "VARCHAR"), ("WDPAID", "BIGINT"), ("tags", "VARCHAR[]"),
            ("meta", 'STRUCT("a" VARCHAR)'), ("geom", "GEOMETRY"),
        ]
        assert string_columns_from_describe(described) == ["NO_TAKE"]

    def test_trim_replace_clause_quotes_and_excludes(self):
        clause = trim_replace_clause(["NO_TAKE", "Odd Name"], exclude=["geom"])
        assert clause.startswith(" REPLACE (")
        assert 'trim("NO_TAKE"' in clause and 'AS "NO_TAKE"' in clause
        assert 'trim("Odd Name"' in clause
        # A geometry column named in the star's EXCLUDE cannot be REPLACEd
        assert trim_replace_clause(["geom"], exclude=["GEOM"]) == ""

    def test_trim_replace_clause_empty_without_columns(self):
        assert trim_replace_clause(None) == ""
        assert trim_replace_clause([]) == ""

    def test_trim_clause_strips_space_tab_newline(self):
        """The emitted SQL trims tabs and newlines too, not just spaces (DuckDB's
        one-argument trim() only removes spaces)."""
        con = duckdb.connect()
        try:
            clause = trim_replace_clause(["a", "b"])
            row = con.execute(
                f"SELECT *{clause} FROM (SELECT 'All ' AS a, e'\t x \n' AS b)"
            ).fetchone()
        finally:
            con.close()
        assert row == ("All", "x")

    def test_query_builder_trims_only_requested_columns(self):
        sql = build_read_reproject_query(
            "dummy.gpkg", source_crs=None, target_crs="EPSG:4326", geom_col="geom",
            trim_columns=["NO_TAKE"],
        )
        assert 'trim("NO_TAKE"' in sql
        assert "* EXCLUDE (geom) REPLACE (" in sql

    def test_query_builder_no_trim_by_default(self):
        sql = build_read_reproject_query(
            "dummy.gpkg", source_crs=None, target_crs="EPSG:4326", geom_col="geom"
        )
        assert "REPLACE" not in sql and "trim(" not in sql

    def _write_geojson(self, path, value):
        feature = {
            "type": "FeatureCollection",
            "crs": {"type": "name", "properties": {"name": "urn:ogc:def:crs:OGC:1.3:CRS84"}},
            "features": [{
                "type": "Feature",
                "properties": {"NO_TAKE": value, "WDPAID": 1},
                "geometry": {"type": "Point", "coordinates": [-122.3, 37.9]},
            }],
        }
        Path(path).write_text(json.dumps(feature))

    def test_st_read_path_trims_end_to_end(self):
        """A GDB/GeoJSON-style source whose category carries a trailing space
        becomes filterable by the clean value, with other columns intact."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src, out = f"{tmpdir}/src.geojson", f"{tmpdir}/out.parquet"
            self._write_geojson(src, "All ")

            convert_to_parquet(source_url=src, destination=out, trim_strings=True, progress=False)

            con = duckdb.connect()
            try:
                value, wdpaid = con.execute(
                    f"SELECT NO_TAKE, WDPAID FROM read_parquet('{out}')"
                ).fetchone()
                n_match = con.execute(
                    f"SELECT COUNT(*) FROM read_parquet('{out}') WHERE NO_TAKE = 'All'"
                ).fetchone()[0]
                cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{out}')").fetchall()]
            finally:
                con.close()
            assert value == "All"
            assert n_match == 1
            assert wdpaid == 1
            assert "_cng_fid" in cols and "geom" in cols

    def test_st_read_path_faithful_by_default(self):
        """Off by default: the source's trailing space is preserved."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src, out = f"{tmpdir}/src.geojson", f"{tmpdir}/out.parquet"
            self._write_geojson(src, "All ")

            convert_to_parquet(source_url=src, destination=out, progress=False)

            con = duckdb.connect()
            try:
                value = con.execute(f"SELECT NO_TAKE FROM read_parquet('{out}')").fetchone()[0]
            finally:
                con.close()
            assert value == "All "

    def test_parquet_path_trims_end_to_end(self):
        """The already-parquet path trims too, keeping the geometry column."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src, out = f"{tmpdir}/src.parquet", f"{tmpdir}/out.parquet"
            con = duckdb.connect(); con.install_extension("spatial"); con.load_extension("spatial")
            con.execute(f"""
                COPY (SELECT ' All ' AS NO_TAKE, 42 AS WDPAID,
                             ST_Point(-122.3, 37.9) AS geom)
                TO '{src}' (FORMAT PARQUET)
            """)

            convert_to_parquet(source_url=src, destination=out, trim_strings=True, progress=False)

            value, wdpaid, is_point = con.execute(f"""
                SELECT NO_TAKE, WDPAID, ST_GeometryType(geom) = 'POINT'
                FROM read_parquet('{out}')
            """).fetchone()
            untrimmed = con.execute(f"SELECT NO_TAKE FROM read_parquet('{src}')").fetchone()[0]
            con.close()
            assert value == "All"
            assert untrimmed == " All "
            assert wdpaid == 42 and is_point

    def test_csv_path_trims_end_to_end(self):
        """CSV point input trims string attributes but leaves coordinates alone."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src, out = f"{tmpdir}/pts.csv", f"{tmpdir}/out.parquet"
            Path(src).write_text('name,latitude,longitude\n"All ",37.9,-122.3\n')

            convert_to_parquet(source_url=src, destination=out, trim_strings=True, progress=False)

            con = duckdb.connect(); con.install_extension("spatial"); con.load_extension("spatial")
            try:
                name, lat, is_point = con.execute(f"""
                    SELECT name, latitude, ST_GeometryType(geom) = 'POINT'
                    FROM read_parquet('{out}')
                """).fetchone()
            finally:
                con.close()
            assert name == "All"
            assert lat == 37.9 and is_point

    def test_get_string_columns_survives_unreadable_source(self):
        """Detection failure must not fail the conversion — trimming is opt-in
        convenience, so an unreadable probe degrades to 'trim nothing'."""
        assert get_string_columns("/nonexistent/nope.gpkg") == []


class TestCsvPointInput:
    """Issue #78: CSV with lat/lon columns -> point GeoParquet."""

    def test_is_csv_file(self):
        assert is_csv_file("a/b/vents.csv")
        assert is_csv_file("s3://bucket/points.tsv")
        assert is_csv_file("https://x/y.CSV")
        assert not is_csv_file("data.parquet")
        assert not is_csv_file("data.shp")

    def test_resolve_latlon_autodetect(self):
        assert _resolve_latlon_columns(["Latitude", "Longitude", "name"]) == ("Latitude", "Longitude")
        assert _resolve_latlon_columns(["LAT", "LON", "v"]) == ("LAT", "LON")
        assert _resolve_latlon_columns(["x", "y", "v"]) == ("y", "x")
        assert _resolve_latlon_columns(["decimalLatitude", "decimalLongitude"]) == (
            "decimalLatitude", "decimalLongitude")

    def test_resolve_latlon_explicit(self):
        cols = ["POINT_Y", "POINT_X", "site"]
        assert _resolve_latlon_columns(cols, lat_column="point_y", lon_column="point_x") == (
            "POINT_Y", "POINT_X")

    def test_resolve_latlon_missing_raises(self):
        with pytest.raises(ValueError, match="latitude"):
            _resolve_latlon_columns(["a", "b", "c"])
        with pytest.raises(ValueError, match="not found"):
            _resolve_latlon_columns(["Latitude", "Longitude"], lon_column="nope")

    def _write_csv(self, tmpdir, header, rows):
        path = os.path.join(tmpdir, "points.csv")
        with open(path, "w") as f:
            f.write(header + "\n")
            for r in rows:
                f.write(",".join(str(v) for v in r) + "\n")
        return path

    def test_csv_converts_to_point_geoparquet(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            csv = self._write_csv(
                tmpdir, "name,Latitude,Longitude,depth",
                [("VentA", 37.8, -122.4, 2500), ("VentB", -33.9, 18.4, 1200)],
            )
            out = os.path.join(tmpdir, "out.parquet")
            convert_to_parquet(source_url=csv, destination=out, progress=False)

            con = duckdb.connect(); con.install_extension("spatial"); con.load_extension("spatial")
            rows = con.execute(f"""
                SELECT _cng_fid, name, depth, ST_X(geom), ST_Y(geom), ST_GeometryType(geom)
                FROM read_parquet('{out}') ORDER BY name
            """).fetchall()
            cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{out}')").fetchall()]
            con.close()

            # (lon, lat) order preserved, POINT geometry, id + attributes carried.
            assert rows[0][3:6] == (-122.4, 37.8, "POINT")
            assert rows[1][3:6] == (18.4, -33.9, "POINT")
            assert "_cng_fid" in cols and "geom" in cols
            assert "name" in cols and "depth" in cols and "Latitude" in cols

    def test_csv_explicit_columns(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            # Non-standard column names require explicit flags.
            csv = self._write_csv(
                tmpdir, "site,YY,XX", [("s1", 10.0, 20.0)],
            )
            out = os.path.join(tmpdir, "out.parquet")
            convert_to_parquet(source_url=csv, destination=out, progress=False,
                               lat_column="YY", lon_column="XX")
            con = duckdb.connect(); con.install_extension("spatial"); con.load_extension("spatial")
            x, y = con.execute(f"SELECT ST_X(geom), ST_Y(geom) FROM read_parquet('{out}')").fetchone()
            con.close()
            assert (x, y) == (20.0, 10.0)

    def test_csv_unresolvable_columns_raises(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            csv = self._write_csv(tmpdir, "a,b,c", [(1, 2, 3)])
            out = os.path.join(tmpdir, "out.parquet")
            with pytest.raises(ValueError, match="auto-detect a latitude"):
                convert_to_parquet(source_url=csv, destination=out, progress=False)

    def test_csv_null_coordinates_yield_null_geometry(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            csv = self._write_csv(
                tmpdir, "name,Latitude,Longitude",
                [("ok", 10.0, 20.0), ("missing", "", "")],
            )
            out = os.path.join(tmpdir, "out.parquet")
            convert_to_parquet(source_url=csv, destination=out, progress=False)  # must not crash
            con = duckdb.connect(); con.install_extension("spatial"); con.load_extension("spatial")
            n_total, n_geom = con.execute(
                f"SELECT COUNT(*), COUNT(geom) FROM read_parquet('{out}')"
            ).fetchone()
            con.close()
            assert n_total == 2 and n_geom == 1  # null-coordinate row kept, geom NULL


class TestConvertToParquet:
    """Test convert_to_parquet functionality."""
    
    @pytest.fixture
    def sample_geojson(self):
        """Create a temporary GeoJSON file for testing."""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.geojson', delete=False) as f:
            f.write("""{
                "type": "FeatureCollection",
                "features": [
                    {
                        "type": "Feature",
                        "properties": {"name": "Feature 1", "value": 100},
                        "geometry": {"type": "Point", "coordinates": [-122.4, 37.8]}
                    },
                    {
                        "type": "Feature",
                        "properties": {"name": "Feature 2", "value": 200},
                        "geometry": {"type": "Point", "coordinates": [-122.5, 37.9]}
                    },
                    {
                        "type": "Feature",
                        "properties": {"name": "Feature 3", "value": 300},
                        "geometry": {"type": "Point", "coordinates": [-122.6, 38.0]}
                    }
                ]
            }""")
            path = f.name
        
        yield path
        
        # Cleanup
        if os.path.exists(path):
            os.remove(path)
    
    @pytest.fixture
    def sample_geojson_with_id(self):
        """Create a GeoJSON file with an existing ID column."""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.geojson', delete=False) as f:
            f.write("""{
                "type": "FeatureCollection",
                "features": [
                    {
                        "type": "Feature",
                        "properties": {"fid": 1, "name": "Feature 1"},
                        "geometry": {"type": "Point", "coordinates": [-122.4, 37.8]}
                    },
                    {
                        "type": "Feature",
                        "properties": {"fid": 2, "name": "Feature 2"},
                        "geometry": {"type": "Point", "coordinates": [-122.5, 37.9]}
                    }
                ]
            }""")
            path = f.name
        
        yield path
        
        if os.path.exists(path):
            os.remove(path)
    
    def test_convert_creates_id_column_when_missing(self, sample_geojson):
        """Test that conversion adds _cng_fid when no ID exists."""
        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
            output_path = f.name
        
        try:
            convert_to_parquet(
                source_url=sample_geojson,
                destination=output_path,
                force_id=True,
                progress=False
            )
            
            # Verify file exists
            assert os.path.exists(output_path)
            assert os.path.getsize(output_path) > 0
            
            # Verify _cng_fid column was added
            con = duckdb.connect()
            cols = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{output_path}')").fetchdf()['column_name'].tolist()
            count = con.execute(f"SELECT COUNT(*) FROM read_parquet('{output_path}')").fetchone()[0]
            ids = con.execute(f"SELECT _cng_fid FROM read_parquet('{output_path}') ORDER BY _cng_fid").fetchdf()['_cng_fid'].tolist()

            assert '_cng_fid' in cols, "Expected _cng_fid column"
            assert count == 3, "Expected 3 features"
            assert ids == [1, 2, 3], "Expected sequential IDs"

            con.close()
            
        finally:
            if os.path.exists(output_path):
                os.remove(output_path)
    
    def test_convert_preserves_source_id_and_adds_cng_fid(self, sample_geojson_with_id):
        """_cng_fid is always created even when source already has a 'fid' column.

        Source ID columns like 'fid' may identify features/geometries rather than rows
        (e.g. multiple rows per site sharing the same fid). _cng_fid is additive and
        the source column is preserved unchanged.
        """
        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
            output_path = f.name

        try:
            convert_to_parquet(
                source_url=sample_geojson_with_id,
                destination=output_path,
                force_id=True,
                progress=False
            )

            con = duckdb.connect()
            cols = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{output_path}')").fetchdf()['column_name'].tolist()
            count = con.execute(f"SELECT COUNT(*) FROM read_parquet('{output_path}')").fetchone()[0]

            assert 'fid' in cols, "Source fid column must be preserved"
            assert '_cng_fid' in cols, "_cng_fid must always be created as a row-unique key"
            assert count == 2, "Expected 2 features"

            # _cng_fid must be unique per row
            ids = con.execute(f"SELECT _cng_fid FROM read_parquet('{output_path}') ORDER BY _cng_fid").fetchdf()['_cng_fid'].tolist()
            assert ids == list(range(1, count + 1)), f"_cng_fid must be 1..N, got {ids}"

            con.close()

        finally:
            if os.path.exists(output_path):
                os.remove(output_path)
    
    def test_parquet_input_with_nonunique_fid_gets_cng_fid(self):
        """Parquet input whose 'fid' is a feature key (not row-unique) still gets
        a row-unique _cng_fid (issue #43).

        Mirrors the TPL Conservation Almanac case: multiple rows share one fid
        (one row per funding program per site). The old parquet path picked 'fid'
        as the id and never synthesized _cng_fid, making the repartition join
        many-to-many. _cng_fid must be 1..N and additive (fid preserved).
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            source = os.path.join(tmpdir, "source.parquet")
            output_path = os.path.join(tmpdir, "out.parquet")

            con = duckdb.connect()
            con.install_extension("spatial")
            con.load_extension("spatial")
            # 3 sites, fid repeated (2 + 2 + 1 = 5 rows): fid is NOT row-unique.
            con.execute(f"""
                COPY (
                    SELECT * FROM (VALUES
                        (42453, 'grant',   ST_Point(-122.4, 37.8)),
                        (42453, 'bond',    ST_Point(-122.4, 37.8)),
                        (42454, 'grant',   ST_Point(-122.5, 37.9)),
                        (42454, 'private', ST_Point(-122.5, 37.9)),
                        (42455, 'grant',   ST_Point(-122.6, 38.0))
                    ) t(fid, program, geom)
                ) TO '{source}' (FORMAT PARQUET)
            """)
            con.close()

            convert_to_parquet(
                source_url=source,
                destination=output_path,
                force_id=True,
                progress=False,
            )

            con = duckdb.connect()
            cols = con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{output_path}')"
            ).fetchdf()['column_name'].tolist()
            assert 'fid' in cols, "Source fid must be preserved"
            assert '_cng_fid' in cols, "_cng_fid must be synthesized even when fid exists"

            count = con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{output_path}')"
            ).fetchone()[0]
            distinct = con.execute(
                f"SELECT COUNT(DISTINCT _cng_fid) FROM read_parquet('{output_path}')"
            ).fetchone()[0]
            assert count == 5 and distinct == 5, (
                f"_cng_fid must be row-unique: {distinct} distinct / {count} rows"
            )
            # fid stays non-unique (proves it was the wrong row key).
            fid_distinct = con.execute(
                f"SELECT COUNT(DISTINCT fid) FROM read_parquet('{output_path}')"
            ).fetchone()[0]
            assert fid_distinct == 3, "fid should remain a (non-unique) feature key"
            con.close()

    def test_parquet_input_preserves_existing_cng_fid(self):
        """A parquet source that already carries _cng_fid is not re-numbered."""
        with tempfile.TemporaryDirectory() as tmpdir:
            source = os.path.join(tmpdir, "source.parquet")
            output_path = os.path.join(tmpdir, "out.parquet")

            con = duckdb.connect()
            con.install_extension("spatial")
            con.load_extension("spatial")
            con.execute(f"""
                COPY (
                    SELECT * FROM (VALUES
                        (100, ST_Point(-122.4, 37.8)),
                        (200, ST_Point(-122.5, 37.9))
                    ) t(_cng_fid, geom)
                ) TO '{source}' (FORMAT PARQUET)
            """)
            con.close()

            convert_to_parquet(
                source_url=source,
                destination=output_path,
                force_id=True,
                progress=False,
            )

            con = duckdb.connect()
            ids = con.execute(
                f"SELECT _cng_fid FROM read_parquet('{output_path}') ORDER BY _cng_fid"
            ).fetchdf()['_cng_fid'].tolist()
            cols = con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{output_path}')"
            ).fetchdf()['column_name'].tolist()
            con.close()

            assert ids == [100, 200], f"existing _cng_fid must be preserved, got {ids}"
            assert cols.count('_cng_fid') == 1, "must not duplicate _cng_fid"

    def test_geoparquet_metadata_is_valid(self, sample_geojson):
        """Test that output has valid GeoParquet metadata."""
        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
            output_path = f.name
        
        try:
            convert_to_parquet(
                source_url=sample_geojson,
                destination=output_path,
                force_id=True,
                progress=False
            )
            
            # Verify GeoParquet metadata exists
            import pyarrow.parquet as pq
            table = pq.read_table(output_path)
            metadata = table.schema.metadata
            
            # Check for geo metadata
            assert b'geo' in metadata, "Expected 'geo' metadata key"
            
        finally:
            if os.path.exists(output_path):
                os.remove(output_path)


class TestGeoParquetCRS:
    """Test that DuckDB 1.5 writes correct CRS metadata in GeoParquet output."""

    def test_wgs84_geojson_has_geo_metadata_with_crs(self):
        """
        GeoJSON (WGS84) → GeoParquet should produce valid geo metadata.

        DuckDB 1.5 writes CRS as PROJJSON in the 'geo' key. For OGC:CRS84/WGS84,
        the CRS field may be omitted (it's the GeoParquet default), which is valid.
        """
        import json
        import pyarrow.parquet as pq

        geojson = {
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "properties": {"name": "test"},
                "geometry": {"type": "Point", "coordinates": [-122.4, 37.8]}
            }]
        }

        with tempfile.NamedTemporaryFile(mode='w', suffix='.geojson', delete=False) as f:
            json.dump(geojson, f)
            src_path = f.name

        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
            output_path = f.name

        try:
            convert_to_parquet(
                source_url=src_path,
                destination=output_path,
                target_crs="EPSG:4326",
                verbose=False,
                progress=False,
            )

            metadata = pq.read_metadata(output_path)
            schema_metadata = metadata.schema.to_arrow_schema().metadata
            assert b'geo' in schema_metadata, "Missing 'geo' metadata key in GeoParquet output"

            geo = json.loads(schema_metadata[b'geo'])
            assert 'columns' in geo, "geo metadata missing 'columns' key"

            # Find the geometry column entry
            geom_cols = geo['columns']
            assert len(geom_cols) > 0, "No geometry columns in geo metadata"

            col_name = list(geom_cols.keys())[0]
            col_meta = geom_cols[col_name]
            assert col_meta.get('encoding') == 'WKB', f"Expected WKB encoding, got {col_meta.get('encoding')}"

            # CRS for WGS84 may be omitted (GeoParquet default) or present as PROJJSON
            crs = col_meta.get('crs')
            if crs is not None:
                assert isinstance(crs, dict), f"CRS should be PROJJSON dict, got {type(crs)}"
                # PROJJSON should have a type field
                assert 'type' in crs, f"PROJJSON CRS missing 'type': {crs}"

        finally:
            for p in [src_path, output_path]:
                if os.path.exists(p):
                    os.remove(p)

    def test_projected_crs_written_to_metadata(self):
        """
        EPSG:3310 → EPSG:4326 reprojection must write CRS metadata.

        After reprojection to WGS84, the output CRS should reflect EPSG:4326/OGC:CRS84.
        Since this is the GeoParquet default, CRS may be absent (valid) or present as PROJJSON.
        """
        import subprocess
        import json
        import shutil
        import pyarrow.parquet as pq

        wgs84_geojson = {
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "properties": {"name": "test"},
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[
                        [-122.4, 37.8], [-122.4, 37.9],
                        [-122.3, 37.9], [-122.3, 37.8],
                        [-122.4, 37.8]
                    ]]
                }
            }]
        }

        with tempfile.NamedTemporaryFile(mode='w', suffix='_src.geojson', delete=False) as f:
            json.dump(wgs84_geojson, f)
            src_path = f.name

        temp_dir = tempfile.mkdtemp()
        shp_path = os.path.join(temp_dir, 'test_3310.shp')

        try:
            result = subprocess.run(
                ['ogr2ogr', '-f', 'ESRI Shapefile', '-t_srs', 'EPSG:3310', shp_path, src_path],
                capture_output=True, text=True, timeout=10
            )
            if result.returncode != 0:
                pytest.skip(f"Could not create projected test data: {result.stderr}")

            with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
                output_path = f.name

            convert_to_parquet(
                source_url=shp_path,
                destination=output_path,
                target_crs="EPSG:4326",
                verbose=False,
                progress=False,
            )

            metadata = pq.read_metadata(output_path)
            schema_metadata = metadata.schema.to_arrow_schema().metadata
            assert b'geo' in schema_metadata, "Missing 'geo' metadata after reprojection"

            geo = json.loads(schema_metadata[b'geo'])
            col_name = list(geo['columns'].keys())[0]
            col_meta = geo['columns'][col_name]

            # Geometry type should be present
            assert 'geometry_types' in col_meta, "Missing geometry_types in geo metadata"

            # CRS either absent (default WGS84) or valid PROJJSON
            crs = col_meta.get('crs')
            if crs is not None:
                assert isinstance(crs, dict), f"CRS should be PROJJSON dict, got {type(crs)}"

        finally:
            for p in [src_path]:
                if os.path.exists(p):
                    os.remove(p)
            if os.path.exists(temp_dir):
                shutil.rmtree(temp_dir)
            if 'output_path' in locals() and os.path.exists(output_path):
                os.remove(output_path)

    def test_nad83_reprojection_preserves_geo_metadata(self):
        """
        EPSG:4269 (NAD83) → EPSG:4326 must produce geo metadata.

        This is the Census TIGER data scenario: geographic→geographic reprojection.
        """
        import subprocess
        import json
        import shutil
        import pyarrow.parquet as pq

        geojson = {
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "properties": {"name": "test"},
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[
                        [-122.4, 37.8], [-122.4, 37.9],
                        [-122.3, 37.9], [-122.3, 37.8],
                        [-122.4, 37.8]
                    ]]
                }
            }]
        }

        with tempfile.NamedTemporaryFile(mode='w', suffix='_src.geojson', delete=False) as f:
            json.dump(geojson, f)
            src_path = f.name

        temp_dir = tempfile.mkdtemp()
        shp_path = os.path.join(temp_dir, 'test_4269.shp')

        try:
            result = subprocess.run(
                ['ogr2ogr', '-f', 'ESRI Shapefile', '-t_srs', 'EPSG:4269', shp_path, src_path],
                capture_output=True, text=True, timeout=10
            )
            if result.returncode != 0:
                pytest.skip(f"Could not create NAD83 test data: {result.stderr}")

            with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
                output_path = f.name

            convert_to_parquet(
                source_url=shp_path,
                destination=output_path,
                target_crs="EPSG:4326",
                verbose=False,
                progress=False,
            )

            metadata = pq.read_metadata(output_path)
            schema_metadata = metadata.schema.to_arrow_schema().metadata
            assert b'geo' in schema_metadata, "Missing 'geo' metadata for NAD83→WGS84"

            geo = json.loads(schema_metadata[b'geo'])
            assert 'columns' in geo
            assert len(geo['columns']) > 0, "No geometry columns in geo metadata"

        finally:
            for p in [src_path]:
                if os.path.exists(p):
                    os.remove(p)
            if os.path.exists(temp_dir):
                shutil.rmtree(temp_dir)
            if 'output_path' in locals() and os.path.exists(output_path):
                os.remove(output_path)

    def test_bbox_column_is_the_declared_covering(self):
        """
        The only bbox struct column is the GeoParquet 1.1 covering (#340).

        This test used to forbid a bbox column (#53), on the belief that DuckDB
        wrote per-row-group spatial statistics for the WKB column. It does not:
        rashid found none, and Portolan requires them (PORTO-FMT-007). The
        friction #53 removed, a bbox attribute in GeoJSON exports, is answered
        by declaring the column a covering, which GDAL hides, and by dropping
        it from the hex and PMTiles outputs (tests/test_geoparquet.py).
        """
        import json

        geojson = {
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "properties": {"name": "test"},
                "geometry": {"type": "Point", "coordinates": [-122.4, 37.8]}
            }]
        }

        with tempfile.NamedTemporaryFile(mode='w', suffix='.geojson', delete=False) as f:
            json.dump(geojson, f)
            src_path = f.name

        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
            output_path = f.name

        try:
            convert_to_parquet(
                source_url=src_path,
                destination=output_path,
                verbose=False,
                progress=False,
            )

            con = duckdb.connect()
            cols = con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{output_path}')"
            ).fetchdf()['column_name'].tolist()
            con.close()

            assert cols.count('bbox') == 1
            import pyarrow.parquet as pq
            geo = json.loads(pq.read_schema(output_path).metadata[b'geo'])
            assert geo['version'] == '1.1.0'
            covering = geo['columns'][geo['primary_column']]['covering']['bbox']
            assert {path[0] for path in covering.values()} == {'bbox'}

        finally:
            for p in [src_path, output_path]:
                if os.path.exists(p):
                    os.remove(p)


class TestReprojection:
    """Test reprojection functionality - critical for catching projection bugs."""
    
    @pytest.fixture
    def sample_projected_shapefile(self):
        """
        Create a shapefile in EPSG:3310 (NAD83/California Albers) for testing reprojection.
        
        Uses projected coordinates in meters that must be reprojected to WGS84 degrees.
        """
        import subprocess
        import json
        import shutil
        
        # Create a simple GeoJSON in WGS84 first (SF Bay Area)
        wgs84_geojson = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"name": "Area 1"},
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [[
                            [-122.4, 37.8], [-122.4, 37.9], 
                            [-122.3, 37.9], [-122.3, 37.8], 
                            [-122.4, 37.8]
                        ]]
                    }
                }
            ]
        }
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='_wgs84.geojson', delete=False) as f:
            json.dump(wgs84_geojson, f)
            wgs84_path = f.name
        
        # Create output directory for shapefile
        temp_dir = tempfile.mkdtemp()
        projected_path = os.path.join(temp_dir, 'test_3310.shp')
        
        try:
            # Use ogr2ogr to reproject to EPSG:3310
            result = subprocess.run(
                ['ogr2ogr', '-f', 'ESRI Shapefile', '-t_srs', 'EPSG:3310', 
                 projected_path, wgs84_path],
                capture_output=True,
                text=True,
                timeout=10
            )
            
            if result.returncode != 0:
                pytest.skip(f"Could not create projected test data: {result.stderr}")
            
            yield projected_path
            
        finally:
            if os.path.exists(wgs84_path):
                os.remove(wgs84_path)
            if os.path.exists(temp_dir):
                shutil.rmtree(temp_dir)
    
    @pytest.fixture
    def sample_nad83_shapefile(self):
        """
        Create a shapefile in EPSG:4269 (NAD83) — the CRS used by all Census TIGER files.

        Source is geographic (EPSG:4269), target is EPSG:4326; reprojection is
        triggered because they differ. Exercises the always_xy := true transform
        path, which must keep coordinates in (lon, lat) order.
        """
        import subprocess
        import json
        import shutil

        wgs84_geojson = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"name": "Area 1"},
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [[
                            [-122.4, 37.8], [-122.4, 37.9],
                            [-122.3, 37.9], [-122.3, 37.8],
                            [-122.4, 37.8]
                        ]]
                    }
                }
            ]
        }

        with tempfile.NamedTemporaryFile(mode='w', suffix='_src.geojson', delete=False) as f:
            json.dump(wgs84_geojson, f)
            src_path = f.name

        temp_dir = tempfile.mkdtemp()
        shp_path = os.path.join(temp_dir, 'test_4269.shp')

        try:
            result = subprocess.run(
                ['ogr2ogr', '-f', 'ESRI Shapefile', '-t_srs', 'EPSG:4269', shp_path, src_path],
                capture_output=True, text=True, timeout=10
            )
            if result.returncode != 0:
                pytest.skip(f"Could not create NAD83 test shapefile: {result.stderr}")
            yield shp_path
        finally:
            if os.path.exists(src_path):
                os.remove(src_path)
            if os.path.exists(temp_dir):
                shutil.rmtree(temp_dir)

    def test_nad83_shapefile_to_wgs84_axis_order(self, sample_nad83_shapefile):
        """
        EPSG:4269 (NAD83) shapefile → EPSG:4326 must produce (lon, lat) = (X, Y).

        Regression test for Census TIGER data. ST_Transform is now invoked with
        always_xy := true so it reads and writes (lon, lat) regardless of authority
        axis order; the output must therefore keep longitude in X.
        """
        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
            output_path = f.name

        try:
            convert_to_parquet(
                source_url=sample_nad83_shapefile,
                destination=output_path,
                target_crs="EPSG:4326",
                verbose=False,
                progress=False,
            )

            con = duckdb.connect()
            con.install_extension('spatial')
            con.load_extension('spatial')

            result = con.execute(f"""
                SELECT
                    MIN(ST_XMin(geom)) as min_x,
                    MAX(ST_XMax(geom)) as max_x,
                    MIN(ST_YMin(geom)) as min_y,
                    MAX(ST_YMax(geom)) as max_y
                FROM read_parquet('{output_path}')
            """).fetchone()
            con.close()

            min_x, max_x, min_y, max_y = result

            # X must be longitude (negative for US west coast), not latitude (~37)
            assert min_x < -100, (
                f"X min is {min_x:.2f} — looks like latitude, not longitude. "
                "Axis swap bug: ST_Transform output is not (lon, lat) — check that "
                "always_xy := true is set."
            )
            assert -123 <= min_x <= -122, f"X min {min_x:.2f} not in expected SF Bay Area lon range"
            assert -123 <= max_x <= -122, f"X max {max_x:.2f} not in expected SF Bay Area lon range"
            assert 37 <= min_y <= 39, f"Y min {min_y:.2f} not in expected SF Bay Area lat range"
            assert 37 <= max_y <= 39, f"Y max {max_y:.2f} not in expected SF Bay Area lat range"

        finally:
            if os.path.exists(output_path):
                os.remove(output_path)

    def test_geojson_coordinate_order_preserved(self):
        """
        GeoJSON inputs must NOT have coordinates flipped.

        RFC 7946 mandates (lon, lat) order for GeoJSON, and GDAL's GeoJSON driver
        honours this. Applying ST_FlipCoordinates to GeoJSON would silently corrupt
        the output. This test guards against that regression.
        """
        import json

        geojson = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {},
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [[
                            [-122.4, 37.8], [-122.4, 37.9],
                            [-122.3, 37.9], [-122.3, 37.8],
                            [-122.4, 37.8]
                        ]]
                    }
                }
            ]
        }

        with tempfile.NamedTemporaryFile(mode='w', suffix='.geojson', delete=False) as f:
            json.dump(geojson, f)
            src_path = f.name

        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
            output_path = f.name

        try:
            convert_to_parquet(
                source_url=src_path,
                destination=output_path,
                target_crs="EPSG:4326",
                verbose=False,
                progress=False,
            )

            con = duckdb.connect()
            con.install_extension('spatial')
            con.load_extension('spatial')

            result = con.execute(f"""
                SELECT MIN(ST_XMin(geom)) as min_x, MIN(ST_YMin(geom)) as min_y
                FROM read_parquet('{output_path}')
            """).fetchone()
            con.close()

            min_x, min_y = result
            assert min_x < -100, (
                f"GeoJSON X min is {min_x:.2f} — looks like latitude. "
                "GeoJSON inputs are being incorrectly flipped."
            )
            assert -123 <= min_x <= -122, f"GeoJSON X min {min_x:.2f} not in expected lon range"
            assert 37 <= min_y <= 39, f"GeoJSON Y min {min_y:.2f} not in expected lat range"

        finally:
            if os.path.exists(src_path):
                os.remove(src_path)
            if os.path.exists(output_path):
                os.remove(output_path)

    @pytest.fixture
    def sample_3d_point_shapefile(self):
        """
        Create a shapefile whose geometry type is reported as '3D Point' (has Z coords).

        DuckDB's spatial extension reads M/Z geometry as BLOB rather than GEOMETRY,
        which silently breaks reprojection, hex aggregation, and PMTiles export.
        This fixture reproduces that scenario so we can verify the flatten-to-2D
        pre-processing step fixes it end-to-end.
        """
        import json
        import shutil
        import subprocess

        # GeoJSON allows Z coordinates in the coordinate arrays (RFC 7946 §3.1.1).
        # ogr2ogr will produce a "3D Point" shapefile from this input.
        geojson_3d = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"name": "A"},
                    "geometry": {"type": "Point", "coordinates": [-122.4, 37.8, 100.0]},
                },
                {
                    "type": "Feature",
                    "properties": {"name": "B"},
                    "geometry": {"type": "Point", "coordinates": [-122.5, 37.9, 200.0]},
                },
                {
                    "type": "Feature",
                    "properties": {"name": "C"},
                    "geometry": {"type": "Point", "coordinates": [-122.6, 38.0, 300.0]},
                },
            ],
        }

        with tempfile.NamedTemporaryFile(mode="w", suffix="_3d.geojson", delete=False) as f:
            json.dump(geojson_3d, f)
            src_path = f.name

        temp_dir = tempfile.mkdtemp()
        shp_path = os.path.join(temp_dir, "test_3d_point.shp")

        try:
            result = subprocess.run(
                ["ogr2ogr", "-f", "ESRI Shapefile", shp_path, src_path],
                capture_output=True, text=True, timeout=10,
            )
            if result.returncode != 0:
                pytest.skip(f"Could not create 3D test shapefile: {result.stderr}")
            yield shp_path
        finally:
            if os.path.exists(src_path):
                os.remove(src_path)
            if os.path.exists(temp_dir):
                shutil.rmtree(temp_dir)

    def test_3d_geometry_flattened_to_2d(self, sample_3d_point_shapefile):
        """
        Shapefiles with 3D (Z) geometry must convert successfully and produce a
        proper GEOMETRY column — not BLOB — in the output GeoParquet.

        Regression test for GitHub issue #50: DuckDB's spatial extension stores
        M/Z geometry types as BLOB rather than GEOMETRY, breaking reprojection,
        hex aggregation, and PMTiles export.  The fix is to pre-process with
        ogr2ogr -dim XY before passing the source to DuckDB.
        """
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
            output_path = f.name

        try:
            convert_to_parquet(
                source_url=sample_3d_point_shapefile,
                destination=output_path,
                target_crs="EPSG:4326",
                verbose=False,
                progress=False,
            )

            con = duckdb.connect()
            con.install_extension("spatial")
            con.load_extension("spatial")

            # Verify row count — 0 rows would indicate the BLOB/reprojection bug
            row_count = con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{output_path}')"
            ).fetchone()[0]
            assert row_count == 3, (
                f"Expected 3 rows, got {row_count}. "
                "0 rows typically means the geometry was stored as BLOB and "
                "ST_Transform silently produced no output."
            )

            # Verify the geometry column is typed as GEOMETRY, not BLOB
            schema = con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{output_path}')"
            ).fetchall()
            geom_col_type = next(
                (row[1] for row in schema if row[0] == "geom"), None
            )
            assert geom_col_type is not None and geom_col_type.startswith("GEOMETRY"), (
                f"Expected geom column type GEOMETRY (or GEOMETRY(...)), got {geom_col_type!r}. "
                "BLOB means 3D/measured geometry was not flattened before writing."
            )

            # Verify coordinates are in valid lon/lat range (SF Bay Area)
            result = con.execute(f"""
                SELECT
                    MIN(ST_XMin(geom)) as min_x,
                    MAX(ST_XMax(geom)) as max_x,
                    MIN(ST_YMin(geom)) as min_y,
                    MAX(ST_YMax(geom)) as max_y
                FROM read_parquet('{output_path}')
            """).fetchone()
            min_x, max_x, min_y, max_y = result
            assert -123 <= min_x <= -122, f"X min {min_x:.2f} not in expected lon range"
            assert 37 <= min_y <= 39, f"Y min {min_y:.2f} not in expected lat range"

            con.close()

        finally:
            if os.path.exists(output_path):
                os.remove(output_path)

    def test_projected_to_wgs84_reprojection(self, sample_projected_shapefile):
        """
        Test that EPSG:3310 (meters) is correctly reprojected to EPSG:4326 (degrees).
        
        This test MUST catch projection bugs where output stays in projected meters.
        """
        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
            output_path = f.name
        
        try:
            # Convert with reprojection
            convert_to_parquet(
                source_url=sample_projected_shapefile,
                destination=output_path,
                target_crs="EPSG:4326",
                verbose=False
            )
            
            # Verify with DuckDB
            con = duckdb.connect()
            con.install_extension('spatial')
            con.load_extension('spatial')
            
            # Check extent
            result = con.execute(f"""
                SELECT 
                    MIN(ST_XMin(geom)) as min_x,
                    MAX(ST_XMax(geom)) as max_x,
                    MIN(ST_YMin(geom)) as min_y,
                    MAX(ST_YMax(geom)) as max_y
                FROM read_parquet('{output_path}')
            """).fetchone()
            
            min_x, max_x, min_y, max_y = result
            
            print(f"\nReprojection test extent: X=[{min_x:.2f}, {max_x:.2f}], Y=[{min_y:.2f}, {max_y:.2f}]")
            
            # CRITICAL: Verify coordinates are in degrees, not meters
            # SF Bay Area should be around lon=-122, lat=37-38
            # If in meters (EPSG:3310), would be huge numbers like X=-200000, Y=180000
            
            # Test 1: Coordinates must be in valid lat/lon range
            assert -180 <= min_x <= 180, f"X min {min_x} not in lon range [-180, 180] - likely still in meters!"
            assert -180 <= max_x <= 180, f"X max {max_x} not in lon range [-180, 180] - likely still in meters!"
            assert -90 <= min_y <= 90, f"Y min {min_y} not in lat range [-90, 90] - likely still in meters!"
            assert -90 <= max_y <= 90, f"Y max {max_y} not in lat range [-90, 90] - likely still in meters!"
            
            # Test 2: Specific SF Bay Area check (our test data location)
            assert -123 <= min_x <= -122, f"X min {min_x} not in expected SF Bay Area lon range"
            assert -123 <= max_x <= -122, f"X max {max_x} not in expected SF Bay Area lon range"
            assert 37 <= min_y <= 39, f"Y min {min_y} not in expected SF Bay Area lat range"
            assert 37 <= max_y <= 39, f"Y max {max_y} not in expected SF Bay Area lat range"
            
            # Test 3: Verify geometries are valid
            invalid_count = con.execute(f"""
                SELECT COUNT(*) FROM read_parquet('{output_path}')
                WHERE NOT ST_IsValid(geom)
            """).fetchone()[0]
            assert invalid_count == 0, f"Found {invalid_count} invalid geometries"

            con.close()

        finally:
            if os.path.exists(output_path):
                os.remove(output_path)


class TestMultipointGeometry:
    """Regression tests for MULTIPOINT sources producing BLOB instead of GEOMETRY (#61)."""

    @pytest.fixture
    def sample_multipoint_gpkg(self):
        """
        Create a GeoPackage with MULTIPOINT geometry.

        DuckDB's ST_Read returns BLOB (not GEOMETRY) for MULTIPOINT sources, which
        causes the output parquet to lack GeoParquet metadata and breaks PMTiles export.
        """
        import shutil
        import subprocess
        import json as _json

        geojson = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"name": "A", "value": 1},
                    "geometry": {
                        "type": "MultiPoint",
                        "coordinates": [[-122.4, 37.8], [-122.5, 37.9]],
                    },
                },
                {
                    "type": "Feature",
                    "properties": {"name": "B", "value": 2},
                    "geometry": {
                        "type": "MultiPoint",
                        "coordinates": [[-122.6, 38.0], [-122.7, 38.1]],
                    },
                },
            ],
        }

        with tempfile.NamedTemporaryFile(mode="w", suffix=".geojson", delete=False) as f:
            _json.dump(geojson, f)
            src_path = f.name

        tmp_dir = tempfile.mkdtemp()
        gpkg_path = os.path.join(tmp_dir, "multipoint.gpkg")

        try:
            result = subprocess.run(
                ["ogr2ogr", "-f", "GPKG", gpkg_path, src_path],
                capture_output=True, text=True, timeout=10,
            )
            if result.returncode != 0:
                pytest.skip(f"Could not create MULTIPOINT test GeoPackage: {result.stderr}")
            yield gpkg_path
        finally:
            if os.path.exists(src_path):
                os.remove(src_path)
            if os.path.exists(tmp_dir):
                shutil.rmtree(tmp_dir)

    def test_multipoint_produces_geometry_column(self, sample_multipoint_gpkg):
        """
        MULTIPOINT sources must produce a GEOMETRY column (not BLOB) in output GeoParquet.

        Regression test for #61: DuckDB's ST_Read returns BLOB for MULTIPOINT geometry;
        the fix is to detect the BLOB column and cast via ST_GeomFromWKB() so that DuckDB
        writes proper GeoParquet column metadata.
        """
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
            output_path = f.name

        try:
            convert_to_parquet(
                source_url=sample_multipoint_gpkg,
                destination=output_path,
                target_crs="EPSG:4326",
                verbose=False,
                progress=False,
            )

            con = duckdb.connect()
            con.install_extension("spatial")
            con.load_extension("spatial")

            # geom must be GEOMETRY, not BLOB
            schema = con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{output_path}')"
            ).fetchall()
            geom_col_type = next((row[1] for row in schema if row[0] == "geom"), None)
            assert geom_col_type is not None and geom_col_type.startswith("GEOMETRY"), (
                f"Expected GEOMETRY column, got {geom_col_type!r}. "
                "BLOB means GeoParquet metadata is missing and PMTiles export will fail."
            )

            # Correct feature count
            row_count = con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{output_path}')"
            ).fetchone()[0]
            assert row_count == 2, f"Expected 2 rows, got {row_count}"

            # Geometry type round-trips correctly
            geom_types = {
                row[0]
                for row in con.execute(
                    f"SELECT DISTINCT ST_GeometryType(geom) FROM read_parquet('{output_path}')"
                ).fetchall()
            }
            assert geom_types == {"MULTIPOINT"}, f"Unexpected geometry types: {geom_types}"

            con.close()
        finally:
            if os.path.exists(output_path):
                os.remove(output_path)

    def test_parquet_input_blob_geometry_cast_to_geometry(self):
        """A parquet input whose geom is a BLOB-typed WKB column must come out as
        GEOMETRY with GeoParquet metadata (issue #61).

        The ST_Read path was fixed in #75, but the parquet-input path
        (process_parquet_input) passed BLOB geometry through unchanged, so a
        MULTIPOINT-derived parquet stayed BLOB and broke PMTiles. No ogr2ogr
        needed — the BLOB-geom source is built directly with DuckDB.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            source = os.path.join(tmpdir, "blob_geom.parquet")
            output_path = os.path.join(tmpdir, "out.parquet")

            con = duckdb.connect()
            con.install_extension("spatial")
            con.load_extension("spatial")
            # ST_AsWKB yields a BLOB column — the exact shape ST_Read emits for
            # MULTIPOINT sources before the cast.
            con.execute(f"""
                COPY (
                    SELECT 'A' AS name,
                           ST_AsWKB(ST_GeomFromText('MULTIPOINT((-122.4 37.8),(-122.5 37.9))')) AS geom
                    UNION ALL
                    SELECT 'B' AS name,
                           ST_AsWKB(ST_GeomFromText('MULTIPOINT((-122.6 38.0),(-122.7 38.1))')) AS geom
                ) TO '{source}' (FORMAT PARQUET)
            """)
            assert con.execute(
                f"SELECT typeof(geom) FROM read_parquet('{source}') LIMIT 1"
            ).fetchone()[0] == "BLOB", "fixture precondition: input geom must be BLOB"
            con.close()

            convert_to_parquet(
                source_url=source,
                destination=output_path,
                force_id=True,
                progress=False,
            )

            con = duckdb.connect()
            con.install_extension("spatial")
            con.load_extension("spatial")
            schema = con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{output_path}')"
            ).fetchall()
            geom_col_type = next((row[1] for row in schema if row[0] == "geom"), None)
            assert geom_col_type is not None and geom_col_type.startswith("GEOMETRY"), (
                f"Expected GEOMETRY column, got {geom_col_type!r}"
            )
            geom_types = {
                row[0] for row in con.execute(
                    f"SELECT DISTINCT ST_GeometryType(geom) FROM read_parquet('{output_path}')"
                ).fetchall()
            }
            assert geom_types == {"MULTIPOINT"}, f"Unexpected geometry types: {geom_types}"
            con.close()

            # GeoParquet metadata (the 'geo' key) must be present.
            import pyarrow.parquet as pq
            metadata = pq.read_table(output_path).schema.metadata or {}
            assert b"geo" in metadata, "Output must carry GeoParquet 'geo' metadata"

    def test_geoarrow_native_input_raises_clear_error(self):
        """A geoarrow-native-encoded parquet (geometry as STRUCT, not WKB) must
        raise a clear, actionable error rather than silently passing the
        non-GEOMETRY column through with no GeoParquet metadata (issue #119).
        """
        import geopandas as gpd
        from shapely.geometry import Polygon

        with tempfile.TemporaryDirectory() as tmpdir:
            source = os.path.join(tmpdir, "geoarrow_native.parquet")
            output_path = os.path.join(tmpdir, "out.parquet")

            gdf = gpd.GeoDataFrame(
                {"name": ["a", "b"]},
                geometry=[
                    Polygon([(-122.5, 37.7), (-122.4, 37.7), (-122.4, 37.8), (-122.5, 37.8)]),
                    Polygon([(-121.5, 38.7), (-121.4, 38.7), (-121.4, 38.8), (-121.5, 38.8)]),
                ],
                crs="EPSG:4326",
            )
            gdf.to_parquet(source, geometry_encoding="geoarrow")

            # Precondition: DuckDB sees the geometry as a STRUCT, not GEOMETRY/BLOB.
            con = duckdb.connect()
            con.install_extension("spatial")
            con.load_extension("spatial")
            geom_type = next(
                row[1] for row in con.execute(
                    f"DESCRIBE SELECT * FROM read_parquet('{source}')"
                ).fetchall() if row[0] == "geometry"
            )
            con.close()
            assert geom_type.upper().startswith("STRUCT"), (
                f"fixture precondition: expected STRUCT geom, got {geom_type}"
            )

            with pytest.raises(ValueError, match="DuckDB cannot ingest directly"):
                convert_to_parquet(
                    source_url=source,
                    destination=output_path,
                    force_id=True,
                    progress=False,
                )
            # Nothing should have been written.
            assert not os.path.exists(output_path)


class TestRowGroupByteCap:
    """The geometry column must be split into multiple row groups by a byte
    budget, not just a row count (regression for #106).

    DuckDB's httpfs reader aborts with "Error: stoi" on a single Parquet column
    chunk larger than ~2.85 GB, so a full-precision geometry column packed into
    one 100k-row group is unreadable over S3/the duckdb-mcp server. write_with_duckdb
    passes ROW_GROUP_SIZE_BYTES so an oversized geometry column is chunked even
    when the row count stays under ROW_GROUP_SIZE.
    """

    # A query producing non-trivial polygon geometry (each ~hundreds of vertices).
    _GEOM_QUERY = (
        "SELECT i AS _cng_fid, "
        "ST_Buffer(ST_Point(i * 1.0, i * 1.0), 1.0, 60) AS geom "
        "FROM range(8000) t(i)"
    )

    def _geom_row_groups(self, path):
        con = duckdb.connect()
        try:
            return con.execute(
                f"SELECT COUNT(*) FROM parquet_metadata('{path}') "
                f"WHERE path_in_schema = 'geom'"
            ).fetchone()[0]
        finally:
            con.close()

    def test_byte_budget_splits_geometry_column(self):
        """A small byte budget splits the geom column into more row groups than the
        default, even with the row-count cap left effectively unlimited."""
        with tempfile.TemporaryDirectory() as tmpdir:
            capped = os.path.join(tmpdir, "capped.parquet")
            default = os.path.join(tmpdir, "default.parquet")

            # row_group_size huge so the BYTE budget is what governs the split.
            write_with_duckdb(self._GEOM_QUERY, capped,
                              row_group_size=10_000_000, row_group_bytes="256kB")
            write_with_duckdb(self._GEOM_QUERY, default,
                              row_group_size=10_000_000)  # default 1GB budget

            capped_groups = self._geom_row_groups(capped)
            default_groups = self._geom_row_groups(default)

            assert default_groups == 1, (
                f"small data should fit one row group at the default {DEFAULT_ROW_GROUP_BYTES} "
                f"budget, got {default_groups}"
            )
            assert capped_groups > default_groups, (
                f"byte budget must split the geom column: capped={capped_groups} "
                f"default={default_groups}"
            )

    def test_byte_cap_preserves_all_rows_and_unique_ids(self):
        """Splitting (and the preserve_insertion_order=false it requires) must not
        drop, duplicate, or corrupt rows; _cng_fid stays row-unique."""
        with tempfile.TemporaryDirectory() as tmpdir:
            out = os.path.join(tmpdir, "capped.parquet")
            write_with_duckdb(self._GEOM_QUERY, out,
                              row_group_size=10_000_000, row_group_bytes="256kB")

            con = duckdb.connect()
            try:
                total, distinct = con.execute(
                    f"SELECT COUNT(*), COUNT(DISTINCT _cng_fid) FROM read_parquet('{out}')"
                ).fetchone()
            finally:
                con.close()

            assert total == 8000, f"expected all 8000 rows, got {total}"
            assert distinct == 8000, f"_cng_fid must stay row-unique, got {distinct} distinct"


class TestFindVectorSources:
    """find_vector_sources discovers .shp, .gdb dirs, and .gpkg/.fgb files (#130)."""

    def test_finds_shapefiles(self):
        with tempfile.TemporaryDirectory() as d:
            shp = os.path.join(d, "data.shp")
            open(shp, "w").close()
            assert find_vector_sources(d) == [shp]

    def test_finds_gdb_directory(self):
        with tempfile.TemporaryDirectory() as d:
            gdb = os.path.join(d, "data.gdb")
            os.makedirs(gdb)
            # place a file inside to confirm we don't recurse into .gdb
            open(os.path.join(gdb, "inner.shp"), "w").close()
            result = find_vector_sources(d)
            assert result == [gdb], "should return .gdb dir, not files inside it"

    def test_finds_gpkg_when_no_shp_or_gdb(self):
        with tempfile.TemporaryDirectory() as d:
            gpkg = os.path.join(d, "data.gpkg")
            open(gpkg, "w").close()
            assert find_vector_sources(d) == [gpkg]

    def test_shp_takes_priority_over_gdb(self):
        with tempfile.TemporaryDirectory() as d:
            shp = os.path.join(d, "data.shp")
            gdb = os.path.join(d, "data.gdb")
            open(shp, "w").close()
            os.makedirs(gdb)
            result = find_vector_sources(d)
            assert result == [shp]

    def test_empty_directory_returns_empty(self):
        with tempfile.TemporaryDirectory() as d:
            assert find_vector_sources(d) == []


class TestDownloadAndExtractS3Rewrite:
    """Any s3:// URL is rewritten to the public https endpoint (#130)."""

    @pytest.fixture(autouse=True)
    def _no_job_s3_settings(self, monkeypatch):
        # Without a job's S3 settings, s3:// reads over NRP's public endpoint (#373).
        for name in ("AWS_S3_ENDPOINT", "AWS_PUBLIC_ENDPOINT", "AWS_ACCESS_KEY_ID"):
            monkeypatch.delenv(name, raising=False)

    def test_arbitrary_bucket_is_rewritten(self):
        """s3://public-ca30x30/raw/ds2788.zip must reach urlretrieve as https."""
        with tempfile.TemporaryDirectory() as d:
            # Provide a real zip so extraction doesn't fail
            import zipfile, io
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w") as zf:
                zf.writestr("placeholder.txt", "x")
            zip_bytes = buf.getvalue()

            def fake_retrieve(url, dest):
                assert url == "https://s3-west.nrp-nautilus.io/public-ca30x30/raw/ds2788.zip", (
                    f"unexpected URL: {url}"
                )
                with open(dest, "wb") as f:
                    f.write(zip_bytes)

            with patch("hexbuild.vector.convert_to_parquet.urlretrieve", fake_retrieve):
                download_and_extract("s3://public-ca30x30/raw/ds2788.zip", d)

    def test_nrp_bucket_still_works(self):
        """s3://nrp-nautilus.io/... (original case) also rewrites correctly."""
        with tempfile.TemporaryDirectory() as d:
            import zipfile, io
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w") as zf:
                zf.writestr("placeholder.txt", "x")
            zip_bytes = buf.getvalue()

            def fake_retrieve(url, dest):
                assert url.startswith("https://s3-west.nrp-nautilus.io/"), f"unexpected URL: {url}"
                with open(dest, "wb") as f:
                    f.write(zip_bytes)

            with patch("hexbuild.vector.convert_to_parquet.urlretrieve", fake_retrieve):
                download_and_extract("s3://nrp-nautilus.io/some/path.zip", d)


# MODIS sinusoidal, exactly as products like FIRED ship it: a complete
# projection definition with no EPSG code and no authority string.
SINUSOIDAL_WKT = (
    'PROJCS["unknown",GEOGCS["unknown",DATUM["unknown",'
    'SPHEROID["unknown",6371007.181,0]],PRIMEM["Greenwich",0],'
    'UNIT["degree",0.0174532925199433]],PROJECTION["Sinusoidal"],'
    'PARAMETER["longitude_of_center",0],PARAMETER["false_easting",0],'
    'PARAMETER["false_northing",0],UNIT["metre",1]]'
)


def _write_gpkg(path, crs):
    """One square polygon in `crs`, at roughly -105.0 lon / 40.0 lat."""
    import geopandas as gpd
    import shapely.geometry as g
    box = g.box(-8_960_000, 4_440_000, -8_959_000, 4_441_000)
    gpd.GeoDataFrame({"id": [1]}, geometry=[box], crs=crs).to_file(path, driver="GPKG")
    return str(path)


class TestCrsWithoutAuthorityCode:
    """
    A source CRS with no EPSG/authority code must still drive reprojection
    (issue #187).

    detect_crs() used to return None for it, and build_read_reproject_query()
    reads None as "no reprojection needed" — so the geometries were written
    unchanged while the GeoParquet claimed lon/lat. Exit code 0, one Warning
    line, projected metres presented as degrees.
    """

    @pytest.mark.timeout(20)
    def test_detect_reports_a_definition_not_nothing(self, tmp_path):
        source = _write_gpkg(tmp_path / "sinu.gpkg", SINUSOIDAL_WKT)
        detected = detect_crs(source)
        assert detected.kind == "definition"
        assert detected.crs is not None
        assert "Sinusoidal" in detected.crs

    @pytest.mark.timeout(20)
    def test_detect_still_prefers_an_epsg_code(self, tmp_path):
        source = _write_gpkg(tmp_path / "epsg.gpkg", "EPSG:3310")
        detected = detect_crs(source)
        assert detected == ("EPSG:3310", "code", "")

    @pytest.mark.timeout(20)
    def test_absent_crs_is_distinct_from_undetectable(self, tmp_path):
        """Assuming the target CRS is defensible for one and a guess for the other."""
        source = _write_gpkg(tmp_path / "nocrs.gpkg", None)
        assert detect_crs(source).kind == "absent"

        missing = detect_crs(str(tmp_path / "does-not-exist.gpkg"))
        assert missing.kind == "undetectable"
        assert missing.crs is None
        assert missing.detail  # carries the reason

    @pytest.mark.timeout(10)
    def test_query_reprojects_from_a_wkt_definition(self):
        query = build_read_reproject_query(
            "dummy.gpkg", source_crs=SINUSOIDAL_WKT,
            target_crs="EPSG:4326", geom_col="geom",
        )
        assert "ST_Transform" in query
        assert "Sinusoidal" in query
        assert "always_xy := true" in query

    @pytest.mark.timeout(10)
    def test_quote_in_a_crs_definition_does_not_break_the_query(self):
        """A definition is interpolated into SQL; a name may contain a quote."""
        quoted = 'PROJCS["Côte d\'Ivoire",UNIT["metre",1]]'
        query = build_read_reproject_query(
            "dummy.gpkg", source_crs=quoted,
            target_crs="EPSG:4326", geom_col="geom",
        )
        assert "d''Ivoire" in query
        # The escaped literal must leave the statement parseable.
        con = duckdb.connect()
        con.execute("INSTALL spatial; LOAD spatial;")
        with pytest.raises(duckdb.Error) as exc:
            con.execute(query)
        # It fails on the missing file, not on a syntax error from the quote.
        assert "syntax" not in str(exc.value).lower()

    @pytest.mark.timeout(60)
    def test_end_to_end_output_is_lon_lat_not_metres(self, tmp_path):
        """The regression: coordinates must be degrees, not sinusoidal metres."""
        source = _write_gpkg(tmp_path / "sinu.gpkg", SINUSOIDAL_WKT)
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(source, out, target_crs="EPSG:4326")

        con = duckdb.connect()
        con.execute("INSTALL spatial; LOAD spatial;")
        x, y = con.execute(
            f"SELECT ST_X(ST_Centroid(geom)), ST_Y(ST_Centroid(geom)) "
            f"FROM read_parquet('{out}')"
        ).fetchone()
        assert -106 < x < -104, f"longitude {x} is not degrees"
        assert 39 < y < 41, f"latitude {y} is not degrees"


def _write_csv(path, n_null=20_480, n_valued=20):
    """
    A CSV whose `late_count` column is empty for the first `n_null` rows and
    integral after that — the shape of any time-ordered file with a column
    introduced in a later reporting era.
    """
    with open(path, "w") as f:
        f.write("id,latitude,longitude,late_count\n")
        for i in range(n_null):
            f.write(f"{i},40.0,-105.0,\n")
        for i in range(n_valued):
            f.write(f"{n_null + i},41.0,-106.0,{i}\n")
    return str(path)


class TestCsvSampleSize:
    """
    A numeric column that is empty in the head of the file must not be typed
    VARCHAR (issue #188).

    read_csv_auto's default 20480-row sample types such a column as VARCHAR
    even though it is cleanly numeric over the whole file, so counts get
    published as strings and SUM() fails outright until the consumer casts.
    """

    def _column_type(self, parquet_path, column):
        con = duckdb.connect()
        con.execute("INSTALL spatial; LOAD spatial;")
        rows = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}')").fetchall()
        return dict((r[0], r[1]) for r in rows)[column]

    @pytest.mark.timeout(120)
    def test_late_numeric_column_is_typed_numerically(self, tmp_path):
        source = _write_csv(tmp_path / "mre.csv")
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(source, out, lat_column="latitude", lon_column="longitude")
        assert self._column_type(out, "late_count") == "BIGINT"

    @pytest.mark.timeout(120)
    def test_sum_works_without_a_cast(self, tmp_path):
        """The consumer-visible symptom: SUM() on a count column."""
        source = _write_csv(tmp_path / "mre.csv")
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(source, out, lat_column="latitude", lon_column="longitude")
        con = duckdb.connect()
        con.execute("INSTALL spatial; LOAD spatial;")
        total = con.execute(f"SELECT SUM(late_count) FROM read_parquet('{out}')").fetchone()[0]
        assert total == sum(range(20))

    @pytest.mark.timeout(120)
    def test_explicit_small_sample_still_available(self, tmp_path):
        """The old behaviour stays reachable for a file too large to scan."""
        source = _write_csv(tmp_path / "mre.csv")
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(source, out, lat_column="latitude", lon_column="longitude",
                           csv_sample_size=20_480)
        assert self._column_type(out, "late_count") == "VARCHAR"


class TestFeatureCountReporting:
    """
    A conversion must say how many rows it wrote, and be able to assert it
    (issue #186).

    A truncated source converted cleanly, exited 0, and produced a log
    byte-identical to a complete run — no signal for a human or a pipeline.
    """

    def _gpkg(self, tmp_path, name, n):
        import geopandas as gpd
        import shapely.geometry as g
        boxes = [g.box(-120.0 + i, 38.0, -119.5 + i, 38.5) for i in range(n)]
        path = str(tmp_path / f"{name}.gpkg")
        gpd.GeoDataFrame({"id": list(range(n))}, geometry=boxes, crs="EPSG:4326").to_file(
            path, driver="GPKG"
        )
        return path

    @pytest.mark.timeout(60)
    def test_row_count_is_logged(self, tmp_path, capsys):
        source = self._gpkg(tmp_path, "full", 6)
        convert_to_parquet(source, str(tmp_path / "out.parquet"))
        assert "Wrote 6 rows" in capsys.readouterr().out

    @pytest.mark.timeout(60)
    def test_a_short_read_is_visible_in_the_log(self, tmp_path, capsys):
        """The two runs must no longer produce identical output."""
        full = self._gpkg(tmp_path, "full", 6)
        convert_to_parquet(full, str(tmp_path / "full.parquet"))
        full_log = capsys.readouterr().out

        truncated = self._gpkg(tmp_path, "truncated", 2)
        convert_to_parquet(truncated, str(tmp_path / "trunc.parquet"))
        trunc_log = capsys.readouterr().out

        assert "Wrote 6 rows" in full_log
        assert "Wrote 2 rows" in trunc_log

    @pytest.mark.timeout(60)
    def test_expect_features_accepts_a_match(self, tmp_path, capsys):
        source = self._gpkg(tmp_path, "full", 6)
        convert_to_parquet(source, str(tmp_path / "out.parquet"), expect_features=6)
        assert "Matches --expect-features 6" in capsys.readouterr().out

    @pytest.mark.timeout(60)
    def test_expect_features_rejects_a_short_read(self, tmp_path):
        source = self._gpkg(tmp_path, "truncated", 2)
        with pytest.raises(FeatureCountMismatch) as exc:
            convert_to_parquet(source, str(tmp_path / "out.parquet"), expect_features=6)
        message = str(exc.value)
        assert "Expected 6" in message and "wrote 2" in message

    @pytest.mark.timeout(60)
    def test_csv_path_also_counts_and_asserts(self, tmp_path):
        source = _write_csv(tmp_path / "mre.csv", n_null=10, n_valued=5)
        with pytest.raises(FeatureCountMismatch):
            convert_to_parquet(source, str(tmp_path / "out.parquet"),
                               lat_column="latitude", lon_column="longitude",
                               expect_features=99)

    @pytest.mark.timeout(30)
    def test_write_returns_the_count_copy_reported(self, tmp_path):
        out = str(tmp_path / "rows.parquet")
        assert write_with_duckdb("SELECT * FROM range(7) t(i)", out) == 7

    @pytest.mark.timeout(60)
    def test_mismatch_blocks_the_s3_upload(self, tmp_path, monkeypatch):
        """
        The count is checked before the upload, so a short read never reaches
        the bucket — the FMMP case was consumed from S3 for two months.
        """
        import hexbuild.vector.convert_to_parquet as cp
        uploads = []
        monkeypatch.setattr(cp, "upload_to_s3", lambda *a, **k: uploads.append(a))

        source = self._gpkg(tmp_path, "truncated", 2)
        with pytest.raises(FeatureCountMismatch):
            cp.convert_to_parquet(source, "s3://bucket/out.parquet", expect_features=6)
        assert uploads == [], "a short read must not be uploaded"

    @pytest.mark.timeout(60)
    def test_matching_count_still_uploads(self, tmp_path, monkeypatch):
        import hexbuild.vector.convert_to_parquet as cp
        uploads = []
        monkeypatch.setattr(cp, "upload_to_s3", lambda *a, **k: uploads.append(a))

        source = self._gpkg(tmp_path, "full", 6)
        cp.convert_to_parquet(source, "s3://bucket/out.parquet", expect_features=6)
        assert len(uploads) == 1


class TestArchiveLayerSelection:
    """Issue #216: --layer on a multi-source archive, and sources that cannot
    be merged. DuckDB's ST_Read segfaults when asked for a layer its source
    does not have, so every one of these must be refused *before* ST_Read."""

    @staticmethod
    def _zip(tmpdir, py_extra_column=False):
        import zipfile
        import geopandas as gpd
        from shapely.geometry import Point, box
        data = Path(tmpdir) / "data"
        data.mkdir()
        gpd.GeoDataFrame({"name": ["a", "b"]}, geometry=[Point(0, 0), Point(1, 1)],
                         crs=4326).to_file(data / "reefs_pt.shp")
        cols = {"name": ["c"], "area": [1.0]} if py_extra_column else {"name": ["c"]}
        gpd.GeoDataFrame(cols, geometry=[box(0, 0, 1, 1)], crs=4326).to_file(data / "reefs_py.shp")
        path = Path(tmpdir) / "reefs.zip"
        with zipfile.ZipFile(path, "w") as z:
            for f in data.iterdir():
                z.write(f, f"data/{f.name}")
        return str(path)

    @staticmethod
    def _rows(path):
        con = duckdb.connect()
        con.execute("LOAD spatial")
        geom = next(r[0] for r in con.execute(f"DESCRIBE SELECT * FROM '{path}'").fetchall()
                    if str(r[1]).upper().startswith("GEOMETRY"))
        return con.execute(
            f'SELECT name, ST_GeometryType("{geom}")::VARCHAR FROM \'{path}\' ORDER BY name'
        ).fetchall()

    @pytest.mark.timeout(60)
    @pytest.mark.parametrize("layer, expected", [
        ("reefs_pt", [("a", "POINT"), ("b", "POINT")]),
        ("reefs_py", [("c", "POLYGON")]),
    ])
    def test_layer_selects_only_its_source(self, layer, expected):
        """The MRE: this segfaulted for both layers."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src = self._zip(tmpdir)
            out = f"{tmpdir}/out.parquet"
            convert_to_parquet(source_url=src, destination=out, layer=layer, progress=False)
            assert self._rows(out) == expected

    @pytest.mark.timeout(60)
    def test_a_layer_in_no_source_is_a_clear_error(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            src = self._zip(tmpdir)
            with pytest.raises(ValueError, match=r"'reefs_typo' is not in any source.*reefs_pt"):
                convert_to_parquet(source_url=src, destination=f"{tmpdir}/o.parquet",
                                   layer="reefs_typo", progress=False)

    @pytest.mark.timeout(60)
    def test_mixed_geometry_archive_without_layer_is_refused(self):
        """Same columns, so DuckDB would happily union a point and a polygon
        layer into one table; refuse and point at --layer."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src = self._zip(tmpdir)
            with pytest.raises(ValueError, match=r"(?s)mixed geometry types.*--layer"):
                convert_to_parquet(source_url=src, destination=f"{tmpdir}/o.parquet",
                                   progress=False)

    @pytest.mark.timeout(60)
    def test_differing_columns_are_refused(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            import geopandas as gpd
            from shapely.geometry import box
            a, b = f"{tmpdir}/a.gpkg", f"{tmpdir}/b.gpkg"
            gpd.GeoDataFrame({"x": [1], "y": ["p"]}, geometry=[box(0, 0, 1, 1)], crs=4326).to_file(a)
            gpd.GeoDataFrame({"y": ["q"], "x": [2]}, geometry=[box(1, 1, 2, 2)], crs=4326).to_file(b)
            # Same count, different order: a positional UNION ALL would
            # silently put x's values under y and vice versa.
            with pytest.raises(ValueError, match="different columns"):
                convert_to_parquet(source_url=[a, b], destination=f"{tmpdir}/o.parquet",
                                   progress=False)

    @pytest.mark.timeout(60)
    def test_a_missing_layer_on_a_single_source_is_a_clear_error(self):
        """Not an archive at all: a --layer typo segfaulted here too."""
        with tempfile.TemporaryDirectory() as tmpdir:
            import geopandas as gpd
            from shapely.geometry import box
            src = f"{tmpdir}/x.gpkg"
            gpd.GeoDataFrame({"n": [1]}, geometry=[box(0, 0, 1, 1)], crs=4326).to_file(src, layer="real")
            with pytest.raises(ValueError, match=r"'nope' is not in .*Available layers: real"):
                convert_to_parquet(source_url=src, destination=f"{tmpdir}/o.parquet",
                                   layer="nope", progress=False)

    @pytest.mark.timeout(60)
    def test_compatible_sources_still_merge(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            import geopandas as gpd
            from shapely.geometry import box
            a, b = f"{tmpdir}/a.gpkg", f"{tmpdir}/b.gpkg"
            for path, name in ((a, "p"), (b, "q")):
                gpd.GeoDataFrame({"name": [name]}, geometry=[box(0, 0, 1, 1)], crs=4326).to_file(path)
            out = f"{tmpdir}/o.parquet"
            convert_to_parquet(source_url=[a, b], destination=out, progress=False)
            assert [r[0] for r in self._rows(out)] == ["p", "q"]


class TestAntimeridianSplit:
    """A feature crossing 180° in a projected source is split there on
    reprojection to EPSG:4326, instead of coming out as a ring that runs the
    long way round (issue #274). DuckDB spatial has no split, so only the
    crossers are split, in Python (GDAL's WRAPDATELINE fails for EPSG:3338).
    """

    @staticmethod
    def _lonlat_box(lon0, lon1, lat0, lat1, n=50):
        """Densified ring of a lon/lat box; longitudes may run past 180."""
        edge = [lon0 + (lon1 - lon0) * i / n for i in range(n)]
        north = [lat0 + (lat1 - lat0) * i / n for i in range(n)]
        return ([(x, lat0) for x in edge] + [(lon1, y) for y in north]
                + [(x, lat1) for x in reversed(edge)][:-1] + [(lon0, y) for y in reversed(north)]
                + [(lon0, lat0)])

    def _source(self, path):
        """Alaska Albers (EPSG:3338): one box across 180°, one west of it."""
        import geopandas as gpd
        from pyproj import Transformer
        from shapely.geometry import Polygon
        to_albers = Transformer.from_crs(4326, 3338, always_xy=True)
        polys = [Polygon([to_albers.transform(x, y) for x, y in self._lonlat_box(*b)])
                 for b in ((178, 182, 52, 54), (170, 172, 52, 54))]
        gpd.GeoDataFrame({"name": ["crosser", "west"]}, geometry=polys, crs=3338).to_file(path)
        return str(path)

    @staticmethod
    def _geodesic_km2(ring):
        from pyproj import Geod
        lons, lats = zip(*ring)
        return abs(Geod(ellps="WGS84").polygon_area_perimeter(lons, lats)[0]) / 1e6

    @pytest.mark.timeout(30)
    def test_crosser_is_split_and_keeps_its_area(self, tmp_path):
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(source_url=self._source(tmp_path / "src.gpkg"),
                           destination=out, progress=False)
        con = duckdb.connect()
        con.execute("LOAD spatial")
        con.execute("SET geometry_always_xy = true")
        import shapely
        rows = {}
        for name, wkb, km2 in con.execute(f"""
                SELECT name, ST_AsWKB(geom), ST_Area_Spheroid(geom) / 1e6
                FROM '{out}'""").fetchall():
            g = shapely.from_wkb(bytes(wkb))
            parts = getattr(g, "geoms", [g])
            span = max(p.bounds[2] - p.bounds[0] for p in parts)
            rows[name] = (span, g.bounds[0], g.bounds[2], km2)

        span, xmin, xmax, km2 = rows["crosser"]
        assert span < 5, f"a part spans {span:.1f}° of longitude"
        assert xmin < -177.9 and xmax > 177.9, "both sides of 180° are kept"
        expected = self._geodesic_km2(self._lonlat_box(178, 182, 52, 54))
        assert km2 == pytest.approx(expected, rel=0.01)

        span, xmin, xmax, km2 = rows["west"]
        assert 169.9 < xmin and xmax < 172.1, "a non-crosser is reprojected as before"

    def test_wrap_only_where_the_result_is_wider_than_180(self):
        sql = build_read_reproject_query("dummy.gpkg", source_crs="EPSG:3338",
                                         target_crs="EPSG:4326", wrap_dateline=True)
        assert "> 180" in sql and "cng_split_dateline(ST_AsWKB(ST_Transform(" in sql
        plain = build_read_reproject_query("dummy.gpkg", source_crs="EPSG:3338",
                                           target_crs="EPSG:4326")
        assert "cng_split_dateline" not in plain

    def test_a_genuinely_wide_feature_is_left_alone(self):
        """Shifting does not narrow a feature that really spans > 180°.

        Densified like a reprojected feature: a bare four-corner box from
        -100 to 100 cannot say which way its edges run.
        """
        import shapely
        from hexbuild.vector.convert_to_parquet import split_dateline_wkb
        wide = shapely.to_wkb(shapely.Polygon(self._lonlat_box(-100, 100, 0, 10, n=200)))
        assert split_dateline_wkb(wide) == wide


    @staticmethod
    def _bowtie(lon0):
        """A self-intersecting ring from lon0 to lon0 + 1 (may run past 180)."""
        return [(lon0, 52.0), (lon0 + 1, 52.6), (lon0 + 1, 52.0), (lon0, 52.6), (lon0, 52.0)]

    def test_an_invalid_crosser_is_repaired_not_raised(self):
        """GEOS's intersection raises on an invalid crosser (issue #315)."""
        import shapely
        from hexbuild.vector.convert_to_parquet import split_dateline_wkb
        wrapped = [((x + 180) % 360 - 180, y) for x, y in self._bowtie(179.5)]
        out = shapely.from_wkb(split_dateline_wkb(shapely.to_wkb(shapely.Polygon(wrapped))))
        assert out.is_valid
        assert out.bounds[0] == pytest.approx(-180) and out.bounds[2] == pytest.approx(180)
        # Same area as the repaired bow-tie, measured where it is continuous
        repaired = shapely.make_valid(shapely.Polygon(self._bowtie(179.5)))
        assert out.area == pytest.approx(repaired.area)

    @pytest.mark.timeout(30)
    def test_an_invalid_crosser_converts_like_any_invalid_feature(self, tmp_path):
        """The #315 MRE: a bow-tie in EPSG:3338, one across 180° and one west of it."""
        import geopandas as gpd
        import shapely
        from pyproj import Transformer
        from shapely.geometry import Polygon
        to_albers = Transformer.from_crs(4326, 3338, always_xy=True)
        polys = [Polygon([to_albers.transform((x + 180) % 360 - 180, y) for x, y in self._bowtie(lon0)])
                 for lon0 in (179.5, 170.5)]
        assert not any(p.is_valid for p in polys)
        src, out = str(tmp_path / "bowtie.gpkg"), str(tmp_path / "out.parquet")
        gpd.GeoDataFrame({"name": ["crosser", "west"]}, geometry=polys, crs=3338).to_file(src)
        convert_to_parquet(source_url=src, destination=out, progress=False)

        con = duckdb.connect()
        con.execute("LOAD spatial")
        con.execute("SET geometry_always_xy = true")
        rows = {name: shapely.from_wkb(bytes(wkb)) for name, wkb in con.execute(
            f"SELECT name, ST_AsWKB(geom) FROM '{out}'").fetchall()}
        crosser, west = rows["crosser"], rows["west"]
        assert crosser.is_valid and west.is_valid
        assert crosser.bounds[0] < -179.4 and crosser.bounds[2] > 179.4
        assert max(p.bounds[2] - p.bounds[0] for p in crosser.geoms) < 1
        # Shifted 9 degrees east, the crosser has the same shape as the other one
        assert crosser.area == pytest.approx(west.area, rel=0.01)


class TestWideAntimeridianCrossers:
    """A feature that crosses 180° and is 180° wide or more is split there too
    (issue #436). It was taken for one that spans as much without crossing, so
    it kept an edge the long way round: a 200° line gained hex cells along the
    rest of its parallel, and a 200° polygon lost most of its own."""

    @staticmethod
    def _wrap(lon):
        import numpy as np
        return (np.asarray(lon) + 180) % 360 - 180

    def _line(self, a, b, lat=-70.0):
        import numpy as np
        lon = np.linspace(a, b, int(b - a) * 4 + 1)
        return np.column_stack([self._wrap(lon), np.full(len(lon), lat)])

    def _ring(self, a, b, south=-72.0, north=-68.0):
        import numpy as np
        return np.concatenate([self._line(a, b, south), self._line(a, b, north)[::-1],
                               self._line(a, b, south)[:1]])

    @staticmethod
    def _split(geom):
        import shapely
        from hexbuild.vector.convert_to_parquet import split_dateline_wkb
        return shapely.from_wkb(split_dateline_wkb(shapely.to_wkb(geom)))

    @staticmethod
    def _longest_step(geom):
        """The longest step in longitude along any line or ring."""
        import numpy as np
        import shapely
        lines = [r for p in shapely.get_parts(geom)
                 for r in ([p.exterior, *p.interiors] if p.geom_type == "Polygon" else [p])]
        return max(np.abs(np.diff(shapely.get_coordinates(x)[:, 0])).max() for x in lines)

    @pytest.mark.parametrize("a,b", [(100, 300), (10, 350), (-300, -100), (170, 380), (0, 400), (0, 800)])
    def test_line_is_cut_and_keeps_its_length(self, a, b):
        import shapely
        out = self._split(shapely.LineString(self._line(a, b)))
        assert out.geom_type == "MultiLineString"
        assert -180 <= out.bounds[0] and out.bounds[2] <= 180
        assert self._longest_step(out) < 1
        assert out.length == pytest.approx(b - a)

    def test_line_keeps_its_direction_and_the_latitude_of_the_cut(self):
        import shapely
        out = self._split(shapely.LineString(
            [(100, 0), (170, 0), (-170, 10), (-100, 10), (-60, 10)]))
        assert [list(p.coords) for p in out.geoms] == [
            [(100, 0), (170, 0), (180, 5)], [(-180, 5), (-170, 10), (-100, 10), (-60, 10)]]

    @pytest.mark.parametrize("a,b", [(100, 300), (10, 350), (-300, -100)])
    def test_polygon_is_cut_and_keeps_its_area(self, a, b):
        import shapely
        out = self._split(shapely.Polygon(self._ring(a, b)))
        assert out.is_valid and out.geom_type == "MultiPolygon"
        assert out.area == pytest.approx(4 * (b - a))
        assert max(p.bounds[2] - p.bounds[0] for p in out.geoms) < 180.1

    def test_hole_across_180_is_kept(self):
        import shapely
        out = self._split(shapely.Polygon(self._ring(100, 300), [self._ring(175, 185, -71, -69)]))
        assert out.is_valid
        assert out.area == pytest.approx(800 - 20)
        assert not out.contains(shapely.Point(179, -70)) and not out.contains(shapely.Point(-179, -70))

    def test_small_crossing_part_of_a_wide_multipolygon(self):
        """The other parts made the whole feature wide, so this was missed."""
        import shapely
        out = self._split(shapely.MultiPolygon(
            [shapely.Polygon(self._ring(*s)) for s in ((178, 182), (-90, -80), (80, 90))]))
        assert out.is_valid
        assert out.area == pytest.approx(4 * 24)
        assert max(p.bounds[2] - p.bounds[0] for p in out.geoms) < 11

    def test_wide_features_that_do_not_cross_are_unchanged(self):
        import shapely
        from hexbuild.vector.convert_to_parquet import split_dateline_wkb
        world = [(x, -10) for x in range(-180, 181)] + [(x, 10) for x in range(180, -181, -1)]
        for geom in (shapely.LineString(self._line(-100, 100)),
                     shapely.Polygon(self._ring(-100, 100)),
                     shapely.Polygon(world),
                     shapely.MultiPoint([(-170, 0), (0, 0), (170, 0)])):
            wkb = shapely.to_wkb(geom)
            assert split_dateline_wkb(wkb) == wkb

    @pytest.mark.timeout(30)
    def test_convert_from_a_polar_crs(self, tmp_path):
        import geopandas as gpd
        import shapely
        from pyproj import Transformer
        to_polar = Transformer.from_crs(4326, 3031, always_xy=True)

        def project(xy):
            return list(zip(*to_polar.transform(xy[:, 0], xy[:, 1])))
        src, out = str(tmp_path / "src.gpkg"), str(tmp_path / "out.parquet")
        gpd.GeoDataFrame(
            {"name": ["line", "polygon", "stays"]},
            geometry=[shapely.LineString(project(self._line(100, 300))),
                      shapely.Polygon(project(self._ring(100, 300))),
                      shapely.LineString(project(self._line(-100, 100)))],
            crs=3031).to_file(src)
        convert_to_parquet(source_url=src, destination=out, progress=False)
        con = duckdb.connect()
        con.execute("LOAD spatial")
        got = {n: shapely.from_wkb(bytes(w)) for n, w in con.execute(
            f"SELECT name, ST_AsWKB(geom) FROM '{out}'").fetchall()}
        assert got["line"].length == pytest.approx(200, abs=0.01)
        assert got["polygon"].area == pytest.approx(800, rel=0.001)
        assert got["stays"].geom_type == "LineString"
        assert got["stays"].length == pytest.approx(200, abs=0.01)
        assert max(self._longest_step(g) for g in (got["line"], got["stays"])) < 1


class TestLongEdgesFollowTheSource:
    """An edge longer than 180° in the reprojected result is followed in the
    source, where it is straight, to see whether it crosses 180° (issue #438).
    Four-corner boxes from EPSG:3857 and EPSG:4269 were read as crossing: a
    world box came out empty, and -170..170 as the 20° on the other side."""

    BOXES = [(-180, 180), (-179, 179), (-170, 170), (-120, 120), (-100, 100), (-80, 80)]

    @staticmethod
    def _convert(tmp_path, geoms, crs):
        import geopandas as gpd
        src, out = str(tmp_path / "src.gpkg"), str(tmp_path / "out.parquet")
        gpd.GeoDataFrame({"i": range(len(geoms))}, geometry=geoms, crs=4326).to_crs(crs).to_file(src)
        convert_to_parquet(source_url=src, destination=out, progress=False)
        return gpd.read_parquet(out).sort_values("i").geometry.tolist(), out

    @pytest.mark.timeout(30)
    @pytest.mark.parametrize("crs", [3857, 4269])
    def test_wide_boxes_keep_their_shape(self, tmp_path, crs):
        from shapely.geometry import box
        got, _ = self._convert(tmp_path, [box(a, 0, b, 10) for a, b in self.BOXES], crs)
        for g, (a, b) in zip(got, self.BOXES):
            assert g.is_valid
            assert g.area == pytest.approx(10 * (b - a), rel=1e-6), (a, b)
            assert g.symmetric_difference(box(a, 0, b, 10)).area < 1e-4

    @pytest.mark.timeout(30)
    def test_wide_box_with_a_hole_and_a_long_line(self, tmp_path):
        import shapely
        from shapely.geometry import box
        got, _ = self._convert(tmp_path, [
            box(-170, 0, 170, 10).difference(box(-150, 2, 150, 8)),
            shapely.LineString([(-170, 0), (170, 10)])], 3857)
        assert got[0].area == pytest.approx(3400 - 1800, rel=1e-6)
        assert got[1].geom_type == "LineString"
        assert got[1].bounds == pytest.approx((-170, 0, 170, 10))

    @pytest.mark.timeout(30)
    def test_sparse_crosser_is_still_split(self, tmp_path):
        """Corners alone, in a CRS where the edges do cross 180°."""
        from shapely.geometry import box
        import geopandas as gpd
        x0, y0, x1, y1 = -2.2e6, 4e5, -1.6e6, 9e5   # EPSG:3338, the Aleutians
        src, out = str(tmp_path / "src.gpkg"), str(tmp_path / "out.parquet")
        gdf = gpd.GeoDataFrame({"i": [0]}, geometry=[box(x0, y0, x1, y1)], crs=3338)
        gdf.to_file(src)
        lons = gdf.to_crs(4326).geometry[0].exterior.xy[0]
        assert min(lons) < -170 and max(lons) > 170, "the fixture crosses"
        convert_to_parquet(source_url=src, destination=out, progress=False)
        g = gpd.read_parquet(out).geometry[0]
        assert g.geom_type == "MultiPolygon" and g.is_valid
        assert max(p.bounds[2] - p.bounds[0] for p in g.geoms) < 15

    @pytest.mark.parametrize("exceptions", [False, True])
    def test_point_outside_the_projection_is_not_an_error(self, exceptions):
        import numpy as np
        from osgeo import osr
        from hexbuild.vector.convert_to_parquet import _lon_transformer
        before = osr.GetUseExceptions()
        (osr.UseExceptions if exceptions else osr.DontUseExceptions)()
        try:
            lon = _lon_transformer("ESRI:54009", "EPSG:4326", 0)(
                np.array([[0.0, 0.0], [1.7e7, 8.9e6], [1e6, 1e6]]))
        finally:
            (osr.UseExceptions if before else osr.DontUseExceptions)()
        assert lon[0] == pytest.approx(0) and lon[2] == pytest.approx(10.04, abs=0.01)
        assert not np.isfinite(lon[1])

    @pytest.mark.timeout(60)
    def test_wide_box_fills_its_own_cells(self, tmp_path):
        """The kept long edges must not look like a crossing to the hex step."""
        from shapely.geometry import box
        from hexbuild.vector.h3_tiling import geom_to_h3_cells, setup_duckdb_connection
        _, out = self._convert(tmp_path, [box(a, 0, b, 10) for a, b in self.BOXES], 3857)
        con = setup_duckdb_connection()
        con.execute(f"CREATE TABLE feats AS SELECT i, geom FROM '{out}'")
        sql = geom_to_h3_cells(con, "feats", zoom=2, keep_cols=["i"])
        lons = con.execute(f"""
            SELECT i, count(*), max(abs(h3_cell_to_lng(cell)))
            FROM (SELECT i, UNNEST(h3id) AS cell FROM ({sql})) GROUP BY i ORDER BY i""").fetchall()
        con.close()
        world = lons[0][1]
        assert world > 400
        for (_, n, far), (a, b) in zip(lons, self.BOXES):
            assert n == pytest.approx(world * (b - a) / 360, rel=0.08), (a, b)
            assert far <= b


class TestOutputIsTwoDimensional:
    """Every feature is written in 2D. The antimeridian split dropped Z from
    the features it cut while the rest of the file kept it (issue #437)."""

    @pytest.mark.timeout(30)
    @pytest.mark.parametrize("crs", [3338, 4326])
    def test_geoparquet_source_with_z(self, tmp_path, crs):
        import geopandas as gpd
        import shapely
        from pyproj import Transformer
        project = Transformer.from_crs(4326, crs, always_xy=True).transform
        # One line across 180° and one west of it
        lines = [shapely.LineString([(*project((x + 180) % 360 - 180, 53), 100.0) for x in lons])
                 for lons in ([179, 179.5, 180.5, 181], [170, 171, 172])]
        src, out = str(tmp_path / "src.parquet"), str(tmp_path / "out.parquet")
        gpd.GeoDataFrame({"name": ["crosser", "west"]}, geometry=lines, crs=crs).to_parquet(src)
        convert_to_parquet(source_url=src, destination=out, progress=False)
        got = gpd.read_parquet(out)
        assert len(got) == 2
        assert not got.geometry.has_z.any()
        assert got.crs.to_epsg() == 4326 or got.crs.to_string() == "OGC:CRS84"


class TestSpatialOrder:
    """Rows are written in Hilbert order, with _cng_fid numbered in it (issue #276)."""

    # Two clusters far apart, listed alternately so source order mixes them
    POINTS = [(-122.0 + 0.01 * i, 37.0) if i % 2 == 0 else (10.0 + 0.01 * i, 50.0) for i in range(40)]

    def _geojson(self, tmp_path):
        features = [
            {"type": "Feature", "properties": {"src": i},
             "geometry": {"type": "Point", "coordinates": list(xy)}}
            for i, xy in enumerate(self.POINTS)
        ]
        path = tmp_path / "points.geojson"
        path.write_text(json.dumps({"type": "FeatureCollection", "features": features}))
        return str(path)

    def _rows(self, path, box="{'min_x': -180, 'min_y': -90, 'max_x': 180, 'max_y': 90}::BOX_2D"):
        con = duckdb.connect()
        con.execute("LOAD spatial")
        rows = con.execute(
            f"SELECT file_row_number, _cng_fid, src, ST_Hilbert(geom, {box}) AS h "
            f"FROM read_parquet('{path}', file_row_number = true) ORDER BY file_row_number"
        ).fetchall()
        con.close()
        return rows

    def test_ids_follow_the_hilbert_curve_and_file_order(self, tmp_path):
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(self._geojson(tmp_path), out, progress=False)
        rows = self._rows(out)
        assert [r[1] for r in rows] == list(range(1, len(self.POINTS) + 1))
        hilbert = [r[3] for r in rows]
        assert hilbert == sorted(hilbert)

    def test_row_groups_hold_one_cluster_each(self, tmp_path):
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(self._geojson(tmp_path), out, row_group_size=10, progress=False)
        con = duckdb.connect()
        con.execute("LOAD spatial")
        spans = con.execute(
            f"SELECT row_group_id, max(ST_X(geom)) - min(ST_X(geom)) "
            f"FROM (SELECT geom, file_row_number // 10 AS row_group_id "
            f"      FROM read_parquet('{out}', file_row_number = true)) GROUP BY 1"
        ).fetchall()
        con.close()
        # Source order alternates clusters, so every 10-row group spanned 130 deg
        assert len(spans) == 4
        assert all(span < 1 for _, span in spans)

    def test_ids_do_not_depend_on_source_order(self, tmp_path):
        """Rows sharing a Hilbert cell get the same ids however the source
        lists them, so a rerun of convert cannot renumber them (issue #396)."""
        con = duckdb.connect()
        con.execute("LOAD spatial")
        # 2,000 points, 4 to a Hilbert cell (~0.0055 deg), each with a column
        # named src that must not shadow the row alias the tiebreak hashes
        rows = ("SELECT i AS src, ST_Point(-120 + (i // 4) * 0.01 + (i % 4) * 1e-5, 39) AS geom "
                "FROM range(2000) t(i)")
        ids = []
        for name, order in [("asc", "src"), ("desc", "src DESC"), ("mixed", "hash(src)")]:
            src_path, out = str(tmp_path / f"{name}.parquet"), str(tmp_path / f"{name}-out.parquet")
            con.execute(f"COPY ({rows} ORDER BY {order}) TO '{src_path}' (FORMAT parquet, ROW_GROUP_SIZE 100)")
            convert_to_parquet(src_path, out, progress=False)
            ids.append(con.execute(f"SELECT src, _cng_fid FROM '{out}' ORDER BY src").fetchall())
        con.close()
        assert ids[0] == ids[1] == ids[2]
        assert sorted(f for _, f in ids[0]) == list(range(1, 2001))

    def test_ids_do_not_depend_on_source_order_ogr(self, tmp_path):
        """The ST_Read path breaks ties the same way (issue #396). OGR's FID
        is a column of the row, and GeoJSON numbers features by position
        unless they carry an id, so each feature carries one: the two files
        then hold the same rows in opposite orders."""
        ids = []
        for name, points in [("fwd", self.TIED), ("rev", self.TIED[::-1])]:
            features = [{"type": "Feature", "id": i, "properties": {"src": i},
                         "geometry": {"type": "Point", "coordinates": list(xy)}}
                        for i, xy in points]
            path, out = tmp_path / f"{name}.geojson", str(tmp_path / f"{name}.parquet")
            path.write_text(json.dumps({"type": "FeatureCollection", "features": features}))
            convert_to_parquet(str(path), out, progress=False)
            con = duckdb.connect()
            ids.append(con.execute(f"SELECT src, _cng_fid FROM '{out}' ORDER BY src").fetchall())
            con.close()
        assert ids[0] == ids[1]

    # 40 points in 10 Hilbert cells, 4 to a cell
    TIED = [(i, (-120 + (i // 4) * 0.01 + (i % 4) * 1e-5, 39.0)) for i in range(40)]

    def test_no_spatial_order_keeps_source_order(self, tmp_path):
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(self._geojson(tmp_path), out, spatial_order=False, progress=False)
        rows = self._rows(out)
        assert sorted((r[1], r[2]) for r in rows) == [(i + 1, i) for i in range(len(self.POINTS))]

    def test_parquet_input_with_projected_coordinates(self, tmp_path):
        """The parquet path orders over the data's own extent, outside lon/lat range."""
        src = str(tmp_path / "src.parquet")
        con = duckdb.connect()
        con.execute("LOAD spatial")
        values = ", ".join(f"({i}, ST_Point({x * 1e5}, {y * 1e5}))" for i, (x, y) in enumerate(self.POINTS))
        con.execute(f"COPY (SELECT * FROM (VALUES {values}) t(src, geom)) TO '{src}' (FORMAT PARQUET)")
        con.close()
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(src, out, progress=False)
        box = "{'min_x': -12200000, 'min_y': 3700000, 'max_x': 1039000, 'max_y': 5000000}::BOX_2D"
        rows = self._rows(out, box)
        assert [r[1] for r in rows] == list(range(1, len(self.POINTS) + 1))
        # Clusters are contiguous in the file
        clusters = [r[2] % 2 for r in rows]
        assert sum(a != b for a, b in zip(clusters, clusters[1:])) == 1

    def test_existing_cng_fid_kept_and_rows_ordered(self, tmp_path):
        src = str(tmp_path / "src.parquet")
        con = duckdb.connect()
        con.execute("LOAD spatial")
        values = ", ".join(f"({i + 1000}, {i}, ST_Point({x}, {y}))" for i, (x, y) in enumerate(self.POINTS))
        con.execute(f"COPY (SELECT * FROM (VALUES {values}) t(_cng_fid, src, geom)) TO '{src}' (FORMAT PARQUET)")
        con.close()
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(src, out, progress=False)
        rows = self._rows(out)
        assert all(fid == src_i + 1000 for _, fid, src_i, _ in rows)
        clusters = [r[2] % 2 for r in rows]
        assert sum(a != b for a, b in zip(clusters, clusters[1:])) == 1

    def test_csv_points_are_ordered(self, tmp_path):
        src = tmp_path / "points.csv"
        src.write_text("src,lon,lat\n" + "\n".join(f"{i},{x},{y}" for i, (x, y) in enumerate(self.POINTS)))
        out = str(tmp_path / "out.parquet")
        convert_to_parquet(str(src), out, progress=False)
        rows = self._rows(out)
        assert [r[1] for r in rows] == list(range(1, len(self.POINTS) + 1))
        clusters = [r[2] % 2 for r in rows]
        assert sum(a != b for a, b in zip(clusters, clusters[1:])) == 1


class TestPolarPolygons:
    """A polygon that contains a pole, written in a polar CRS, converts to a
    (lon, lat) polygon that still contains the pole and keeps its area
    (issue #322). ST_Transform writes its ring with a vertex at every
    longitude; before the fix ST_MakeValid reduced it to lines."""

    @staticmethod
    def _lat_circle(lat, n=360):
        return [(-180 + 360 * i / n, lat) for i in range(n)]

    @staticmethod
    def _geodesic_circle(lat, lon, radius_km, n=360):
        from pyproj import Geod
        geod = Geod(ellps="WGS84")
        return [geod.fwd(lon, lat, 360 * i / n, radius_km * 1000)[:2] for i in range(n)]

    @staticmethod
    def _km2(ring):
        from pyproj import Geod
        lons, lats = zip(*ring)
        return abs(Geod(ellps="WGS84").polygon_area_perimeter(lons, lats)[0]) / 1e6

    def _convert(self, tmp_path, crs, shell, holes=()):
        import geopandas as gpd
        from pyproj import Transformer
        from shapely.geometry import Polygon
        to_polar = Transformer.from_crs(4326, crs, always_xy=True)
        poly = Polygon([to_polar.transform(x, y) for x, y in shell],
                       [[to_polar.transform(x, y) for x, y in h] for h in holes])
        assert poly.is_valid
        src, out = str(tmp_path / "src.gpkg"), str(tmp_path / "out.parquet")
        gpd.GeoDataFrame({"name": ["f"]}, geometry=[poly], crs=crs).to_file(src)
        convert_to_parquet(source_url=src, destination=out, progress=False)
        con = duckdb.connect()
        con.execute("LOAD spatial")
        con.execute("SET geometry_always_xy = true")
        import shapely
        wkb, km2 = con.execute(
            f"SELECT ST_AsWKB(geom), ST_Area_Spheroid(geom) / 1e6 FROM '{out}'").fetchone()
        con.close()
        return shapely.from_wkb(bytes(wkb)), km2, out

    CASES = {
        # name: (crs, shell, holes, a point inside, points outside)
        "cap at 80 N": (3413, ("circle", 80), [], (0, 89), [(0, 70)]),
        "cap at 80 S": (3031, ("circle", -80), [], (100, -89), [(100, -70)]),
        "Antarctica-sized cap at 70 S": (3031, ("circle", -70), [], (45, -85), [(45, -60)]),
        "cap off the pole, N": (3413, ("geodesic", 87, 30, 600), [], (0, 89.9),
                                [(-150, 80), (30, 80)]),
        "cap off the pole, S": (3031, ("geodesic", -86, 120, 700), [], (0, -89.9),
                                [(-60, -80), (120, -78)]),
        "ring with the pole as its hole": (3031, ("circle", -70), [("circle", -80)],
                                           (10, -75), [(10, -85), (10, -65)]),
    }

    def _ring(self, spec):
        return self._lat_circle(spec[1]) if spec[0] == "circle" else self._geodesic_circle(*spec[1:])

    @pytest.mark.timeout(60)
    @pytest.mark.parametrize("case", list(CASES))
    def test_pole_containing_polygon_keeps_the_pole_and_its_area(self, tmp_path, case):
        import shapely
        crs, shell_spec, hole_specs, inside, outsides = self.CASES[case]
        shell, holes = self._ring(shell_spec), [self._ring(h) for h in hole_specs]
        g, km2, _ = self._convert(tmp_path, crs, shell, holes)

        assert g.geom_type in ("Polygon", "MultiPolygon"), g.geom_type
        expected = self._km2(shell) - sum(self._km2(h) for h in holes)
        assert km2 == pytest.approx(expected, rel=0.01)
        assert g.contains(shapely.Point(inside))
        for p in outsides:
            assert not g.contains(shapely.Point(p)), p
        assert -180 <= g.bounds[0] and g.bounds[2] <= 180

    @pytest.mark.timeout(60)
    def test_a_converted_polar_cap_hexes_over_the_pole(self, tmp_path):
        from hexbuild.vector.h3_tiling import geom_to_h3_cells, setup_duckdb_connection
        _, _, out = self._convert(tmp_path, 3413, self._lat_circle(80))
        con = setup_duckdb_connection()
        con.execute(f"CREATE TABLE feats AS SELECT name, geom FROM '{out}'")
        sql = geom_to_h3_cells(con, "feats", zoom=2, keep_cols=["name"])
        lats = [r[0] for r in con.execute(f"""
            SELECT h3_cell_to_lat(cell) FROM (SELECT UNNEST(h3id) AS cell FROM ({sql}))
        """).fetchall()]
        pole = con.execute("SELECT h3_latlng_to_cell(90, 0, 2)").fetchone()[0]
        cells = {r[0] for r in con.execute(
            f"SELECT UNNEST(h3id) FROM ({sql})").fetchall()}
        con.close()
        assert pole in cells, "the cell at the pole is filled"
        assert min(lats) > 79, "no cell south of the cap"
        assert len(lats) > 30, f"the cap fills its area, got {len(lats)} cells"


class TestGeoParquetSource:
    """A GeoParquet source is reprojected, split at the antimeridian and
    repaired like any other source (issue #327). It used to be passed
    through, so a projected file kept its metres."""

    @staticmethod
    def _read(out):
        import json
        import pyarrow.parquet as pq
        import shapely
        geo = json.loads(pq.read_schema(out).metadata[b"geo"])
        col = geo["primary_column"]
        con = duckdb.connect()
        con.execute("LOAD spatial")
        con.execute("SET geometry_always_xy = true")
        rows = con.execute(f"""
            SELECT name, ST_AsWKB("{col}"), ST_IsValid("{col}"), ST_Area_Spheroid("{col}") / 1e6
            FROM '{out}' ORDER BY name""").fetchall()
        con.close()
        return {n: (shapely.from_wkb(bytes(w)), v, a) for n, w, v, a in rows}

    def _convert(self, tmp_path, gdf, ext):
        src, out = str(tmp_path / f"src{ext}"), str(tmp_path / f"out{ext}.parquet")
        gdf.to_parquet(src) if ext == ".parquet" else gdf.to_file(src)
        convert_to_parquet(source_url=src, destination=out, progress=False)
        return self._read(out)

    @pytest.mark.timeout(60)
    def test_a_projected_geoparquet_converts_like_a_geopackage(self, tmp_path):
        import geopandas as gpd
        from pyproj import Transformer
        from shapely.geometry import Polygon
        to_albers = Transformer.from_crs(4326, 3338, always_xy=True)
        box_ll = TestAntimeridianSplit._lonlat_box
        polys = [Polygon([to_albers.transform(x, y) for x, y in box_ll(*b)])
                 for b in ((178, 182, 52, 54), (170, 172, 52, 54))]
        gdf = gpd.GeoDataFrame({"name": ["crosser", "west"]}, geometry=polys, crs=3338)
        from_gpkg = self._convert(tmp_path, gdf, ".gpkg")
        from_parquet = self._convert(tmp_path, gdf, ".parquet")

        g, valid, km2 = from_parquet["crosser"]
        assert valid and g.geom_type == "MultiPolygon", "the crosser is split at 180"
        assert max(p.bounds[2] - p.bounds[0] for p in g.geoms) < 5
        assert g.bounds[0] < -177.9 and g.bounds[2] > 177.9
        assert km2 == pytest.approx(from_gpkg["crosser"][2], rel=1e-6)
        g, valid, _ = from_parquet["west"]
        assert 169.9 < g.bounds[0] and g.bounds[2] < 172.1, "reprojected to lon/lat"

    @pytest.mark.timeout(60)
    def test_a_crs_without_a_code_is_read_from_its_projjson(self, tmp_path):
        import geopandas as gpd
        from shapely.geometry import box
        # ESRI:102003 (USA Contiguous Albers) has no EPSG code, so DuckDB
        # carries it as PROJJSON. Its origin is 96 W, 37.5 N.
        gdf = gpd.GeoDataFrame({"name": ["origin"]}, geometry=[box(-1000, -1000, 1000, 1000)],
                               crs="ESRI:102003")
        g, valid, _ = self._convert(tmp_path, gdf, ".parquet")["origin"]
        assert valid
        assert g.centroid.x == pytest.approx(-96, abs=0.01)
        assert g.centroid.y == pytest.approx(37.5, abs=0.01)

    @pytest.mark.timeout(60)
    def test_an_invalid_feature_is_repaired(self, tmp_path):
        import geopandas as gpd
        from shapely.geometry import Polygon, box
        bowtie = Polygon([(10, 10), (12, 12), (12, 10), (10, 12), (10, 10)])
        gdf = gpd.GeoDataFrame({"name": ["bowtie", "ok"]},
                               geometry=[bowtie, box(20, 20, 21, 21)], crs=4326)
        rows = self._convert(tmp_path, gdf, ".parquet")
        assert all(valid for _, valid, _ in rows.values())
        assert rows["bowtie"][0].area == pytest.approx(2.0)

    @pytest.mark.timeout(60)
    def test_a_lon_lat_geoparquet_keeps_its_coordinates(self, tmp_path):
        import geopandas as gpd
        from shapely.geometry import box
        gdf = gpd.GeoDataFrame({"name": ["a"]}, geometry=[box(-122.5, 37.5, -122.0, 38.0)], crs=4326)
        g, _, _ = self._convert(tmp_path, gdf, ".parquet")["a"]
        assert g.bounds == pytest.approx((-122.5, 37.5, -122.0, 38.0))

    def test_parquet_type_crs(self):
        assert parquet_type_crs("GEOMETRY('EPSG:3338')") == "EPSG:3338"
        assert parquet_type_crs("GEOMETRY('{\"name\":\"O''Brien\"}')") == '{"name":"O\'Brien"}'
        assert parquet_type_crs("GEOMETRY") is None
        assert parquet_type_crs("BLOB") is None

    def test_same_crs_ignores_axis_order(self):
        assert same_crs("OGC:CRS84", "EPSG:4326")
        assert not same_crs("EPSG:3338", "EPSG:4326")


class TestRepeatedColumnNames:
    """A source whose attribute table repeats a field name converts, with the
    repeats renamed (issue #314). ArcInfo coverage exports truncate names to
    10 characters, so shapefiles carry such repeats, and DuckDB will not bind
    them.
    """

    @staticmethod
    def _shapefile(tmp_path):
        """Three fields, the third renamed in the DBF header to repeat the first."""
        import geopandas as gpd
        from shapely.geometry import Point
        path = tmp_path / "dup.shp"
        gpd.GeoDataFrame(
            {"C_FINT_LEN": [1, 2, 3], "name": ["a", "b", "c"], "C_FINT_LXX": [10, 20, 30]},
            geometry=[Point(i, i) for i in range(3)], crs=4326,
        ).to_file(path)
        dbf = tmp_path / "dup.dbf"
        raw = bytearray(dbf.read_bytes())
        # Field descriptors are 32 bytes each, from byte 32; the name is the first 11
        for off in range(32, raw.index(0x0D), 32):
            if raw[off:off + 10] == b"C_FINT_LXX":
                raw[off:off + 10] = b"C_FINT_LEN"
        dbf.write_bytes(bytes(raw))
        return str(path)

    def test_unique_column_names(self):
        from hexbuild.vector.convert_to_parquet import unique_column_names
        assert unique_column_names(["a", "B", "b", "A", "a_2"]) == ["a", "B", "b_2", "A_3", "a_2"]
        assert unique_column_names(["x", "y"]) == ["x", "y"]

    @pytest.mark.timeout(30)
    def test_repeats_are_renamed_and_keep_their_values(self, tmp_path):
        src = self._shapefile(tmp_path)
        from osgeo import ogr
        ds = ogr.Open(src)
        defn = ds.GetLayer(0).GetLayerDefn()
        assert [defn.GetFieldDefn(i).GetName() for i in range(defn.GetFieldCount())] == \
            ["C_FINT_LEN", "name", "C_FINT_LEN"]
        del defn, ds

        out = str(tmp_path / "out.parquet")
        convert_to_parquet(source_url=src, destination=out, progress=False)
        con = duckdb.connect()
        rows = con.execute(
            f"SELECT C_FINT_LEN, name, C_FINT_LEN_2 FROM '{out}' ORDER BY name").fetchall()
        assert rows == [(1, "a", 10), (2, "b", 20), (3, "c", 30)]

    def test_a_source_without_repeats_reads_plainly(self, tmp_path):
        import geopandas as gpd
        from shapely.geometry import Point
        from hexbuild.vector.convert_to_parquet import st_read_sql
        path = str(tmp_path / "plain.gpkg")
        gpd.GeoDataFrame({"a": [1]}, geometry=[Point(0, 0)], crs=4326).to_file(path)
        assert st_read_sql(path, None) == f"ST_Read('{path}')"
        assert st_read_sql("missing.gpkg", "x") == "ST_Read('missing.gpkg', layer='x')"
