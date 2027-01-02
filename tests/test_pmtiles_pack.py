"""Tests for writing tile-join's .mbtiles as a .pmtiles (#457)."""

import gzip
import json
import shutil
import sqlite3
import struct
import subprocess

import numpy as np
import pytest

from hexbuild.vector import pmtiles_pack
from hexbuild.vector.pmtiles import _decode_directory, read_pmtiles_metadata
from hexbuild.vector.pmtiles_pack import _directories, _varints, pack_pmtiles

needs_tippecanoe = pytest.mark.skipif(
    not (shutil.which("tippecanoe") and shutil.which("tile-join")),
    reason="tippecanoe and tile-join are in the project image, not installed here")


def _mbtiles(path, tiles, images=None):
    """A file laid out as tippecanoe's: *tiles* is {(z, x, y): data}, y from the north."""
    con = sqlite3.connect(path)
    con.executescript("""
        CREATE TABLE metadata (name text, value text);
        CREATE TABLE map (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_id TEXT);
        CREATE TABLE images (zoom_level integer, tile_data blob, tile_id text);
        CREATE UNIQUE INDEX images_id ON images (zoom_level, tile_id);""")
    zooms = [z for z, _, _ in tiles] or [0]
    con.executemany("INSERT INTO metadata VALUES (?, ?)", [
        ("name", "x"), ("format", "pbf"), ("minzoom", min(zooms)), ("maxzoom", max(zooms)),
        ("center", "-1.5,2.25,3"), ("bounds", "-180.0,-85.0,180.0,85.0"),
        ("json", json.dumps({"vector_layers": [{"id": "x", "fields": {"a": "Number"}}]}))])
    for (z, x, y), data in tiles.items():
        con.execute("INSERT INTO map VALUES (?, ?, ?, ?)", (z, x, 2 ** z - 1 - y, data.hex()))
        con.execute("REPLACE INTO images VALUES (?, ?, ?)", (z, data, data.hex()))
    con.commit()
    return con


def _entries(path):
    """Every addressed tile of an archive, {tile_id: data}, and its header's counts."""
    raw = open(path, "rb").read()
    root, root_n, _, _, leaf, _, data, data_n, *counts = struct.unpack_from("<11Q", raw, 8)
    assert data + data_n == len(raw)
    out, stack = {}, [(root, root_n)]
    while stack:
        at, size = stack.pop()
        for tile_id, run, offset, length in _decode_directory(gzip.decompress(raw[at:at + size])):
            if run == 0:
                stack.append((leaf + offset, length))
            for i in range(run):
                out[tile_id + i] = raw[data + offset:data + offset + length]
    return out, counts


def test_varints():
    values = np.array([0, 1, 127, 128, 300, 2 ** 32, 2 ** 53 + 1])
    buf, pos, got = _varints(values), 0, []
    while pos < len(buf):
        from hexbuild.vector.pmtiles import _read_varint
        v, pos = _read_varint(buf, pos)
        got.append(v)
    assert got == values.tolist()
    assert _varints(np.array([], dtype=np.int64)) == b""


def test_tiles_follow_the_hilbert_curve_and_repeats_are_stored_once(tmp_path):
    # z1 in PMTiles order is (0,0), (0,1), (1,1), (1,0).
    tiles = {(0, 0, 0): b"root", (1, 1, 0): b"d", (1, 1, 1): b"sea", (1, 0, 1): b"sea",
             (1, 0, 0): b"a"}
    _mbtiles(tmp_path / "t.mbtiles", tiles).close()
    out = tmp_path / "t.pmtiles"
    done = pack_pmtiles(str(tmp_path / "t.mbtiles"), str(out))
    assert done == {"tiles": 5, "contents": 4, "bytes": out.stat().st_size}
    got, counts = _entries(out)
    assert got == {0: b"root", 1: b"a", 2: b"sea", 3: b"sea", 4: b"d"}
    assert counts == [5, 4, 4]          # the two sea tiles are one entry
    header = out.read_bytes()[:127]
    assert list(header[96:102]) == [1, 2, 1, 1, 0, 1]
    assert struct.unpack_from("<4iB2i", header, 102) == (
        -1800000000, -850000000, 1800000000, 850000000, 3, -15000000, 22500000)
    assert read_pmtiles_metadata(str(out))["vector_layers"][0]["id"] == "x"


def test_a_large_archive_uses_leaf_directories():
    n = 100_000
    lengths = np.random.default_rng(0).integers(100, 100_000, n)
    offsets = np.cumsum(lengths) - lengths
    ids = np.arange(n) * 3
    root, leaves = _directories(ids, np.ones(n, dtype=int), lengths, offsets)
    assert len(root) <= 16384 - 127 and leaves
    got = []
    for first, run, at, size in _decode_directory(gzip.decompress(root)):
        assert run == 0
        part = _decode_directory(gzip.decompress(leaves[at:at + size]))
        assert part[0][0] == first
        got += part
    assert got == list(zip(ids.tolist(), [1] * n, offsets.tolist(), lengths.tolist()))


def test_an_incomplete_file_is_refused(tmp_path):
    con = _mbtiles(tmp_path / "t.mbtiles", {(0, 0, 0): b"a", (1, 0, 0): b"b"})
    con.execute("DELETE FROM images WHERE zoom_level = 1")
    con.commit()
    out = tmp_path / "t.pmtiles"
    with pytest.raises(ValueError, match="no image"):
        pack_pmtiles(str(tmp_path / "t.mbtiles"), str(out))
    _mbtiles(tmp_path / "e.mbtiles", {}).close()
    with pytest.raises(ValueError, match="no tiles"):
        pack_pmtiles(str(tmp_path / "e.mbtiles"), str(out))
    with pytest.raises(FileNotFoundError):
        pack_pmtiles(str(tmp_path / "none.mbtiles"), str(out))
    assert not out.exists()


@needs_tippecanoe
@pytest.mark.timeout(120)
def test_same_archive_as_tile_join_writes(tmp_path, monkeypatch):
    """Every tile, the header and the metadata match tile-join's own .pmtiles."""
    monkeypatch.setattr(pmtiles_pack, "_BATCH", 500)
    rng = np.random.default_rng(1)
    parts = []
    for i, (west, east) in enumerate([(-170, 0), (0, 170)]):
        src = tmp_path / f"{i}.geojsonl"
        lon, lat = rng.uniform(west, east, 3000), rng.uniform(-80, 80, 3000)
        src.write_text("\n".join(json.dumps({
            "type": "Feature", "properties": {"a": n % 7, "b": "é"},
            "geometry": {"type": "Point", "coordinates": [x, y]}})
            for n, (x, y) in enumerate(zip(lon, lat))))
        parts.append(str(tmp_path / f"{i}.pmtiles"))
        subprocess.run(["tippecanoe", "-q", "-l", "x", "-r1", "-z", "7", "-o", parts[-1], str(src)],
                       check=True)
    for name in ("direct.pmtiles", "m.mbtiles"):
        subprocess.run(["tile-join", "-q", "-pk", "--force", "-o", str(tmp_path / name), *parts],
                       check=True)
    done = pack_pmtiles(str(tmp_path / "m.mbtiles"), str(tmp_path / "packed.pmtiles"))
    direct, _ = _entries(tmp_path / "direct.pmtiles")
    packed, _ = _entries(tmp_path / "packed.pmtiles")
    assert packed == direct and done["tiles"] == len(direct) > 4096

    a, b = ((tmp_path / f).read_bytes()[:127] for f in ("direct.pmtiles", "packed.pmtiles"))
    assert a[96:102] == b[96:102] and a[118] == b[118]
    for at in (102, 106, 110, 114, 119, 123):       # bounds and center, to 1e-6 degrees
        assert abs(struct.unpack_from("<i", a, at)[0] - struct.unpack_from("<i", b, at)[0]) <= 10
    a, b = (read_pmtiles_metadata(str(tmp_path / f)) for f in ("direct.pmtiles", "packed.pmtiles"))
    for m in (a, b):
        m.pop("generator_options")      # the output's own name
        m["antimeridian_adjusted_bounds"] = [
            round(float(v), 4) for v in m["antimeridian_adjusted_bounds"].split(",")]
    # tile-join names the tileset after its output file.
    for key in ("name", "description"):
        a.pop(key), b.pop(key)
    assert a == b
