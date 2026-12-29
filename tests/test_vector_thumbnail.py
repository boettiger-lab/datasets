"""Thumbnails of a vector dataset drawn with its default style (issue #340)."""

import json
import sys

import duckdb
import numpy as np
import pytest

gdal = pytest.importorskip("osgeo.gdal")

from cng_datasets.vector.thumbnail import (  # noqa: E402
    UnsupportedExpression,
    evaluate,
    parse_color,
    referenced_properties,
    render_thumbnail,
)


def _png(png):
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    gdal.FileFromMemBuffer("/vsimem/v.png", png)
    ds = gdal.Open("/vsimem/v.png")
    arr = np.stack([ds.GetRasterBand(i + 1).ReadAsArray() for i in range(ds.RasterCount)], -1)
    ds = None
    gdal.Unlink("/vsimem/v.png")
    return arr


@pytest.fixture(scope="module")
def parquet(tmp_path_factory):
    """A 10 x 10 grid of squares over California, A in the west half and B in the
    east, and one placeholder far out in the Pacific that a filter hides."""
    path = tmp_path_factory.mktemp("vt") / "grid.parquet"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute(f"""COPY (
        SELECT i AS id, CASE WHEN i % 10 < 5 THEN 'A' ELSE 'B' END AS kind, i * 1.0 AS v,
               ST_MakeEnvelope(-122 + (i % 10) * 0.2, 36 + (i // 10) * 0.2,
                               -122 + (i % 10) * 0.2 + 0.19, 36 + (i // 10) * 0.2 + 0.19) AS geom
        FROM range(100) t(i)
        UNION ALL SELECT 999, 'placeholder', NULL, ST_MakeEnvelope(-170, 0, -169, 1)
    ) TO '{path}' (FORMAT PARQUET)""")
    return str(path)


def _style(colour, flt=None, outline=False):
    fill = {"id": "grid-fill", "type": "fill", "source": "data", "source-layer": "grid",
            "paint": {"fill-color": colour, "fill-opacity": 1.0}}
    if flt is not None:
        fill["filter"] = flt
    layers = [fill]
    if outline:
        layers.append({"id": "grid-outline", "type": "line", "source": "data", "source-layer": "grid",
                       "paint": {"line-color": "#000000", "line-width": 1, "line-opacity": 1}})
        if flt is not None:
            layers[-1]["filter"] = flt
    layers.append({"id": "labels", "type": "symbol", "source": "data", "source-layer": "grid",
                   "layout": {"text-field": ["get", "kind"]}})
    return {"version": 8, "sources": {"data": {"type": "vector", "url": "pmtiles://grid.pmtiles"}},
            "layers": layers}


MATCH = ["match", ["get", "kind"], "A", "#ff0000", "B", "#0000ff", "#00ff00"]
NOT_PLACEHOLDER = ["!=", ["get", "kind"], "placeholder"]


class TestExpressions:
    def test_match_case_step(self):
        p = {"kind": "A", "v": 7.0}
        assert evaluate(MATCH, p) == "#ff0000"
        assert evaluate(["case", ["!", ["has", "x"]], "#cccccc", "#000000"], p) == "#cccccc"
        assert evaluate(["step", ["get", "v"], "a", 5, "b", 10, "c"], p) == "b"
        assert evaluate(["match", ["to-string", ["get", "v"]], ["7", "8"], 1, 0], p) == 1

    def test_comparisons_and_legacy_filters(self):
        p = {"Range": "No Range", "n": 3}
        assert evaluate(["!=", ["get", "Range"], "No Range"], p) is False
        assert evaluate(["!=", "Range", "No Range"], p) is False      # legacy form
        assert evaluate(["in", "n", 1, 2, 3], p) is True
        assert evaluate(["all", [">", ["get", "n"], 2], ["<", ["get", "n"], 4]], p) is True
        assert evaluate([">", ["get", "missing"], 2], p) is False

    def test_numbers(self):
        p = {"a": "12", "b": 4}
        assert evaluate(["/", ["to-number", ["get", "a"], 0], ["to-number", ["get", "b"], 1]], p) == 3
        assert evaluate(["to-number", ["get", "x"], -1e30], {"x": "1930s"}) == -1e30
        assert evaluate(["interpolate", ["linear"], ["get", "b"], 0, 0, 8, 100], p) == 50

    def test_an_unknown_operator_is_an_error(self):
        with pytest.raises(UnsupportedExpression):
            evaluate(["within", {"type": "Polygon"}], {})

    def test_referenced_properties(self):
        assert referenced_properties(["case", NOT_PLACEHOLDER, MATCH, "#000"]) == ["kind"]
        assert referenced_properties(["==", "Range", "x"]) == ["Range"]

    def test_parse_color(self):
        assert parse_color("#abc") == (170, 187, 204, 1.0)
        assert parse_color("rgba(1, 2, 3, 0.5)") == (1, 2, 3, 0.5)


class TestRender:
    def test_classes_are_drawn_in_their_colours(self, parquet):
        img = _png(render_thumbnail(_style(MATCH, NOT_PLACEHOLDER), parquet))
        assert img.shape == (384, 512, 3)
        px = {tuple(p) for p in img.reshape(-1, 3)}
        assert (255, 0, 0) in px and (0, 0, 255) in px
        assert (0, 255, 0) not in px                      # the placeholder is filtered out
        assert tuple(img[0, 0]) == (244, 244, 242)        # background in the margin
        # West half red, east half blue, framed on the grid alone.
        row = img[192]
        red = np.flatnonzero((row == [255, 0, 0]).all(1))
        blue = np.flatnonzero((row == [0, 0, 255]).all(1))
        assert red.max() < blue.min()
        assert len(red) + len(blue) > 200                  # the grid fills the frame

    def test_without_the_filter_the_frame_zooms_out_to_the_placeholder(self, parquet):
        img = _png(render_thumbnail(_style(MATCH), parquet))
        filled = (img != [244, 244, 242]).any(-1)
        assert filled.mean() < 0.05                       # a speck, as data-workflows warned

    def test_opacity_blends_with_the_background(self, parquet):
        sty = _style("#000000", NOT_PLACEHOLDER)
        sty["layers"][0]["paint"]["fill-opacity"] = 0.5
        img = _png(render_thumbnail(sty, parquet))
        assert tuple(img[192, 256]) == (122, 122, 121)

    def test_outline_layer_draws_polygon_boundaries(self, parquet):
        img = _png(render_thumbnail(_style("#ffffff", NOT_PLACEHOLDER, outline=True), parquet))
        px = {tuple(p) for p in img.reshape(-1, 3)}
        assert (0, 0, 0) in px and (255, 255, 255) in px

    def test_a_style_from_build_style(self, parquet, tmp_path):
        """The styles cng-datasets builds evaluate here, as the GeoParquet's own columns."""
        from cng_datasets.vector.style import paint_for, maplibre_style
        colour = ["case", ["==", ["typeof", ["get", "v"]], "number"],
                  ["step", ["to-number", ["get", "v"]], "#440154", 50, "#fde725"], "#cccccc"]
        paint, outline = paint_for("fill", colour)
        sty = maplibre_style("fill", paint, outline, "Grid by v", "grid.pmtiles", "grid", "test")
        img = _png(render_thumbnail(sty, parquet))
        px = {tuple(p) for p in img.reshape(-1, 3)}
        assert len(px) > 3  # two classes, the no-data grey, blended at 0.7, and outlines

    def test_everything_filtered_is_an_error(self, parquet):
        with pytest.raises(ValueError, match="no feature"):
            render_thumbnail(_style(MATCH, ["==", ["get", "kind"], "nothing"]), parquet)


def test_cli(parquet, tmp_path, monkeypatch):
    from cng_datasets import cli
    style = tmp_path / "s.json"
    style.write_text(json.dumps(_style(MATCH, NOT_PLACEHOLDER)))
    out = tmp_path / "t.png"
    monkeypatch.setattr(sys, "argv", ["cng-datasets", "vector-thumbnail", "--style", str(style),
                                      "--parquet", parquet, "--output", str(out), "--size", "256"])
    cli.main()
    assert _png(out.read_bytes()).shape == (192, 256, 3)


# --- One long line that doubles back on itself (#408) ---------------------------

@pytest.fixture(scope="module")
def track(tmp_path_factory):
    """One LINESTRING of 300,000 vertices: 1,000 noisy passes back and forth
    across two degrees, each from and to a random latitude, so the passes cross
    one another thousands of times, like a GPS track of an animal commuting."""
    rng = np.random.default_rng(408)
    xs, ys = [], []
    for k in range(1000):
        x0, x1 = (-121.0, -119.0) if k % 2 == 0 else (-119.0, -121.0)
        y0, y1 = rng.uniform(36.0, 36.5, 2)
        t = np.linspace(0, 1, 300)
        xs.append(x0 + (x1 - x0) * t + rng.normal(0, 1e-4, 300))
        ys.append(y0 + (y1 - y0) * t + rng.normal(0, 1e-4, 300))
    coords = np.column_stack([np.concatenate(xs), np.concatenate(ys)])
    wkt = "LINESTRING (" + ", ".join(f"{x:.6f} {y:.6f}" for x, y in coords) + ")"
    path = tmp_path_factory.mktemp("track") / "track.parquet"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute(f"COPY (SELECT 1 AS id, ST_GeomFromText(?) AS geom) TO '{path}' (FORMAT PARQUET)", [wkt])
    return str(path)


def _line_style():
    return {"version": 8, "sources": {"data": {"type": "vector", "url": "pmtiles://t.pmtiles"}},
            "layers": [{"id": "lines", "type": "line", "source": "data", "source-layer": "t",
                        "paint": {"line-color": "#1565c0", "line-width": 1}}]}


class TestLongLine:
    @pytest.mark.timeout(60)
    def test_lines_simplify_without_preserving_topology(self, track):
        """About 2 vertices a pass. Preserving topology keeps far more on a line
        that crosses itself, and is too slow on this one to run here (#408)."""
        from cng_datasets.vector.thumbnail import _simplified_sql
        con = duckdb.connect()
        con.execute("LOAD spatial")
        tol = 2.0 / 512 / 2                       # half a pixel of the track's frame, in degrees
        kept = con.execute(f"SELECT ST_NPoints({_simplified_sql('geom', tol)}) FROM '{track}'").fetchall()[0][0]
        print(f"kept {kept:,} of 300,000 vertices")
        assert kept < 15_000

    def test_small_polygons_still_preserve_topology(self):
        from cng_datasets.vector.thumbnail import _simplified_sql
        con = duckdb.connect()
        con.execute("LOAD spatial")
        tiny = "ST_MakeEnvelope(0, 0, 0.001, 0.001)"
        empty = con.execute(f"SELECT ST_IsEmpty({_simplified_sql(tiny, 0.01)})").fetchall()[0][0]
        assert not empty

    @pytest.mark.timeout(300)
    def test_draws_in_bounded_time_and_memory(self, track):
        import resource
        import time
        t = time.time()
        img = _png(render_thumbnail(_line_style(), track))
        took = time.time() - t
        peak_gb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1e6
        print(f"drew the track in {took:.1f} s; process peak RSS {peak_gb:.2f} GB")
        blue = (np.abs(img.astype(int) - [21, 101, 192]).sum(-1) < 60).mean()
        assert blue > 0.05                        # the passes cover the frame's middle band
        assert took < 10 and peak_gb < 1.5        # main took 36 s and 3.8 GB here

    def test_a_translucent_line_counts_once_where_it_crosses_itself(self, tmp_path):
        """MapLibre draws one feature once: its own crossings do not darken."""
        path = tmp_path / "x.parquet"
        con = duckdb.connect()
        con.execute("INSTALL spatial; LOAD spatial")
        con.execute(f"COPY (SELECT 1 AS id, ST_GeomFromText('LINESTRING (-121 36, -119 38, -119 36, "
                    f"-121 38, -121 36.5, -119 37.5)') AS geom) TO '{path}' (FORMAT PARQUET)")
        sty = _line_style()
        sty["layers"][0]["paint"].update({"line-color": "#000000", "line-opacity": 0.5})
        img = _png(render_thumbnail(sty, str(path)))
        drawn = {tuple(p) for p in img.reshape(-1, 3)} - {(244, 244, 242)}
        assert drawn == {(122, 122, 121)}

    @pytest.mark.parametrize("width,expected", [(1, 1), (3, 3), (5, 5)])
    def test_line_width_is_drawn_on_the_raster(self, width, expected):
        from cng_datasets.vector.thumbnail import _widen
        count = np.zeros((21, 21), dtype=np.uint16)
        count[10, :] = 1
        widened = _widen(count, int(width / 2))
        assert (widened[:, 10] > 0).sum() == expected
        assert widened.max() == 1
