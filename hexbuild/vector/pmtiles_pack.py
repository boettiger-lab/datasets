"""Write an ``.mbtiles`` from tile-join as a ``.pmtiles``, without decoding tiles (#457).

Given a ``.pmtiles`` output, tile-join first joins into an mbtiles (SQLite)
file, on every core, and then copies the finished tiles into the archive on one
thread that mostly waits for the disk. In one pod, the copy leaves the join's
cpu request idle. The chunked build therefore stops tile-join at the
``.mbtiles`` and makes the copy here, in a pod of 1 cpu. Running tile-join again
on the ``.mbtiles`` would do it too, but it decodes and joins every tile anew.

The tiles are copied byte for byte. Their lengths come from SQLite first, so the
directories are written before the data and no second temporary copy is needed.
"""

import gzip
import json
import os
import sqlite3
import struct
from typing import Dict, Tuple

import numpy as np

_HEADER_LEN = 127
#: A reader fetches the header and root directory in one 16 KiB request.
_ROOT_LIMIT = 16384 - _HEADER_LEN
_TILE_TYPES = {"pbf": 1, "png": 2, "jpg": 3, "jpeg": 3, "webp": 4, "avif": 5}
_BATCH = 100_000


def _tile_ids(zoom: np.ndarray, column: np.ndarray, tms_row: np.ndarray) -> np.ndarray:
    """PMTiles tile ids: all of z0, then z1, ..., each zoom along a Hilbert curve."""
    ids = np.empty(len(zoom), dtype=np.int64)
    for z in np.unique(zoom):
        at = np.flatnonzero(zoom == z)
        z = int(z)
        x = column[at].copy()
        y = (1 << z) - 1 - tms_row[at]      # mbtiles counts rows from the south
        d = np.full(len(at), (4 ** z - 1) // 3, dtype=np.int64)
        for bit in range(z - 1, -1, -1):
            s = 1 << bit
            rx, ry = (x >> bit) & 1, (y >> bit) & 1
            d += s * s * ((3 * rx) ^ ry)
            x &= s - 1
            y &= s - 1
            flip = (ry == 0) & (rx == 1)
            x[flip], y[flip] = s - 1 - x[flip], s - 1 - y[flip]
            swap = ry == 0
            x[swap], y[swap] = y[swap], x[swap]
        ids[at] = d
    return ids


def _varints(values: np.ndarray) -> bytes:
    """LEB128 varints of non-negative integers, concatenated."""
    values = np.asarray(values, dtype=np.uint64)
    size = np.ones(len(values), dtype=np.int64)
    rest = values >> np.uint64(7)
    while rest.any():
        size += rest > 0
        rest >>= np.uint64(7)
    start = np.cumsum(size) - size
    out = np.zeros(int(size.sum()), dtype=np.uint8)
    for i in range(int(size.max(initial=0))):
        at = np.flatnonzero(size > i)
        byte = (values[at] >> np.uint64(7 * i)) & np.uint64(0x7F)
        out[start[at] + i] = byte.astype(np.uint8) | np.where(size[at] > i + 1, 0x80, 0).astype(np.uint8)
    return out.tobytes()


def _directory(ids, runs, lengths, offsets) -> bytes:
    """One gzipped PMTiles v3 directory."""
    ids, lengths, offsets = (np.asarray(a, dtype=np.int64) for a in (ids, lengths, offsets))
    coded = offsets + 1
    follows = offsets[1:] == offsets[:-1] + lengths[:-1]
    coded[1:][follows] = 0                  # "directly after the previous entry"
    return gzip.compress(b"".join([
        _varints(np.array([len(ids)])), _varints(np.diff(ids, prepend=0)),
        _varints(runs), _varints(lengths), _varints(coded)]), mtime=0)


def _directories(ids, runs, lengths, offsets) -> Tuple[bytes, bytes]:
    """(root, leaves). Leaves are used only when one directory is too large."""
    if len(ids) <= 16384:
        root = _directory(ids, runs, lengths, offsets)
        if len(root) <= _ROOT_LIMIT:
            return root, b""
    leaf_size = 4096
    while True:
        leaves, first, sizes = [], [], []
        for i in range(0, len(ids), leaf_size):
            part = slice(i, i + leaf_size)
            leaves.append(_directory(ids[part], runs[part], lengths[part], offsets[part]))
            first.append(int(ids[i]))
            sizes.append(len(leaves[-1]))
        starts = np.cumsum(sizes) - np.array(sizes)
        root = _directory(first, np.zeros(len(first)), sizes, starts)   # run 0 marks a leaf
        if len(root) <= _ROOT_LIMIT:
            return root, b"".join(leaves)
        leaf_size *= 2


def _metadata_json(meta: Dict[str, str]) -> dict:
    """The archive's metadata, with the keys tile-join itself gives a .pmtiles."""
    out = {k: v for k, v in meta.items()
           if k not in ("minzoom", "maxzoom", "bounds", "center", "json")}
    for key in ("strategies", "tippecanoe_decisions"):
        if key in out:
            out[key] = json.loads(out[key])
    out.update(json.loads(meta.get("json") or "{}"))    # vector_layers, tilestats
    return out


def pack_pmtiles(mbtiles: str, output: str) -> Dict[str, int]:
    """Write the tiles of *mbtiles*, as tippecanoe or tile-join lays it out, to
    the PMTiles v3 archive *output*.

    Returns ``{"tiles", "contents", "bytes"}``: the addressed tiles, the
    distinct ones stored, and the archive's size. *output* appears only once it
    is complete.
    """
    if not os.path.exists(mbtiles):
        raise FileNotFoundError(mbtiles)
    con = sqlite3.connect(f"file:{os.path.abspath(mbtiles)}?mode=ro", uri=True)
    try:
        meta = dict(con.execute("SELECT name, value FROM metadata"))
        ids, rows, lengths = [], [], []
        cursor = con.execute(
            "SELECT m.zoom_level, m.tile_column, m.tile_row, i.rowid, length(i.tile_data) "
            "FROM map m LEFT JOIN images i "
            "ON i.zoom_level = m.zoom_level AND i.tile_id = m.tile_id")
        while batch := cursor.fetchmany(_BATCH):
            if any(r[3] is None for r in batch):
                raise ValueError(f"{mbtiles}: a tile in its map has no image; the file is incomplete.")
            z, x, y, row, length = np.array(batch, dtype=np.int64).T
            ids.append(_tile_ids(z, x, y))
            rows.append(row.astype(np.uint32))
            lengths.append(length.astype(np.uint32))
        if not ids:
            raise ValueError(f"{mbtiles} holds no tiles.")
        ids, rows, lengths = (np.concatenate(a) for a in (ids, rows, lengths))
        order = np.argsort(ids)
        ids, rows, lengths = ids[order], rows[order], lengths[order]
        del order
        n = len(ids)

        # Each image is stored once, where the first tile that uses it falls.
        # numpy keeps the last value assigned to a repeated index, hence [::-1].
        first = np.zeros(int(rows.max()) + 1, dtype=np.uint32)
        first[rows[::-1]] = np.arange(n - 1, -1, -1, dtype=np.uint32)
        is_first = first[rows] == np.arange(n, dtype=np.uint32)
        stored = np.where(is_first, lengths, 0).astype(np.int64)
        data_bytes = int(stored.sum())
        offsets = (np.cumsum(stored) - stored)[first[rows]]
        del stored, first
        # Neighbours along the curve that share an image become one entry.
        starts = np.flatnonzero(np.concatenate(
            [[True], (ids[1:] != ids[:-1] + 1) | (rows[1:] != rows[:-1])]))
        runs = np.diff(starts, append=n)
        root, leaves = _directories(ids[starts], runs, lengths[starts], offsets[starts])
        n_entries = len(starts)
        del ids, offsets, starts, runs
        rows, lengths = rows[is_first], lengths[is_first]

        def tile(row):
            return con.execute("SELECT tile_data FROM images WHERE rowid = ?", (int(row),)).fetchone()[0]

        metadata = gzip.compress(json.dumps(_metadata_json(meta), ensure_ascii=False).encode(), mtime=0)
        at_metadata = _HEADER_LEN + len(root)
        at_leaves = at_metadata + len(metadata)
        at_data = at_leaves + len(leaves)
        west, south, east, north = (round(float(v) * 1e7) for v in meta["bounds"].split(","))
        lon, lat, center_zoom = meta["center"].split(",")
        header = b"PMTiles\x03" + struct.pack(
            "<11Q6B4iB2i",
            _HEADER_LEN, len(root), at_metadata, len(metadata), at_leaves, len(leaves),
            at_data, data_bytes, n, n_entries, len(rows),
            1, 2, 2 if tile(rows[0])[:2] == b"\x1f\x8b" else 1,     # clustered; gzip codes
            _TILE_TYPES.get(meta.get("format"), 0),
            int(meta["minzoom"]), int(meta["maxzoom"]), west, south, east, north,
            int(float(center_zoom)), round(float(lon) * 1e7), round(float(lat) * 1e7))
        assert len(header) == _HEADER_LEN

        partial = output + ".partial"
        with open(partial, "wb", buffering=1 << 20) as f:
            f.write(header + root + metadata + leaves)
            for row, length in zip(rows, lengths):
                data = tile(row)
                if len(data) != length:
                    raise ValueError(f"{mbtiles}: image {row} changed size while it was read.")
                f.write(data)
            size = f.tell()
        if size != at_data + data_bytes:
            raise ValueError(f"{output}: wrote {size} bytes, expected {at_data + data_bytes}.")
        os.replace(partial, output)
        return {"tiles": n, "contents": len(rows), "bytes": size}
    finally:
        con.close()
