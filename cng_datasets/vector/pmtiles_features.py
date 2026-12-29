"""Count the features in a PMTiles archive against its GeoParquet (#416).

A lossless build (``--pmtiles-no-drop``, #383) is meant to hold every
feature at its high zooms. This reads the archive's tiles at chosen zooms,
collects the distinct ``_cng_fid`` in them, and anti-joins those ids with
the GeoParquet's rows.

A polygon a few square metres in size can collapse to zero area on the tile
grid, and tippecanoe then drops it whatever its flags: 12 parcels of
0.03-4.1 m² in the CA parcels of SchmidtDSE/geo-workflows#1104. So a missing
polygon smaller than ``min_area_m2`` is logged with its area but does not
fail the check. A missing point or line always fails an enforced zoom.

The tile decoder is a minimal reader of the Mapbox Vector Tile protobuf: it
reads each layer's keys and values and each feature's tags, and skips the
geometry, which is all the check needs.
"""

import gzip
import os
import struct
from concurrent.futures import ProcessPoolExecutor
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

import numpy as np

from .pmtiles import (
    _INTERNAL_COMPRESSION_POS,
    _LEAF_DIRS_OFFSET_POS,
    _PMTILES_HEADER_LEN,
    _ROOT_DIR_OFFSET_POS,
    _TILE_DATA_OFFSET_POS,
    _decode_directory,
    _read_range,
)

ID_FIELD = "_cng_fid"
#: Missing polygons below this area are slivers the tile grid erases (#416).
DEFAULT_MIN_AREA_M2 = 5.0
_TILE_COMPRESSION_POS = 98     # 1=none, 2=gzip, 3=brotli, 4=zstd
_LISTED = 50                   # missing features printed per zoom


# --- Tile ids -----------------------------------------------------------------

def zoom_tile_range(zoom: int) -> Tuple[int, int]:
    """The PMTiles tile ids of *zoom*: ``[first, stop)``."""
    first = sum(4 ** z for z in range(zoom))
    return first, first + 4 ** zoom


def tile_entries(source: str, zooms: Iterable[int]) -> Tuple[int, List[Tuple[int, int, int]]]:
    """``(tile compression, [(tile_id, absolute offset, length), ...])`` of the
    tiles at *zooms*. Leaf directories outside those zooms' id ranges are not
    read. A run of repeated tiles is listed once: its features are the same."""
    header = _read_range(source, 0, _PMTILES_HEADER_LEN)
    if header[:7] != b"PMTiles" or header[7] != 3:
        raise ValueError(f"{source!r} is not a PMTiles v3 archive.")
    root_offset, root_length = struct.unpack_from("<QQ", header, _ROOT_DIR_OFFSET_POS)
    leaf_base = struct.unpack_from("<Q", header, _LEAF_DIRS_OFFSET_POS)[0]
    data_base = struct.unpack_from("<Q", header, _TILE_DATA_OFFSET_POS)[0]
    internal = header[_INTERNAL_COMPRESSION_POS]
    tile_compression = header[_TILE_COMPRESSION_POS]
    if internal not in (1, 2) or tile_compression not in (1, 2):
        raise ValueError(f"{source!r}: only uncompressed or gzip PMTiles are supported.")
    ranges = [zoom_tile_range(z) for z in zooms]

    def wanted(lo: int, hi: int) -> bool:
        return any(lo < stop and first < hi for first, stop in ranges)

    def read_dir(offset: int, length: int):
        blob = _read_range(source, offset, length)
        return _decode_directory(gzip.decompress(blob) if internal == 2 else blob)

    out = []
    stack = [(root_offset, root_length)]
    while stack:
        entries = read_dir(*stack.pop())
        for i, (tile_id, run_length, offset, length) in enumerate(entries):
            if run_length == 0:
                # A leaf covers ids from its own up to the next entry's.
                hi = entries[i + 1][0] if i + 1 < len(entries) else 1 << 62
                if wanted(tile_id, hi):
                    stack.append((leaf_base + offset, length))
            elif wanted(tile_id, tile_id + run_length):
                out.append((tile_id, data_base + offset, length))
    out.sort(key=lambda e: e[1])
    return tile_compression, out


# --- Vector tile decoding -------------------------------------------------------

def _varint(buf, pos: int):
    value = shift = 0
    while True:
        byte = buf[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if byte < 0x80:
            return value, pos
        shift += 7


def _fields(buf, start: int = 0, end: Optional[int] = None):
    """Yield ``(field number, wire type, value)`` of a protobuf message. A
    length-delimited value is ``(start, end)`` into *buf*."""
    pos, end = start, len(buf) if end is None else end
    while pos < end:
        key, pos = _varint(buf, pos)
        field, wire = key >> 3, key & 7
        if wire == 0:
            value, pos = _varint(buf, pos)
        elif wire == 2:
            n, pos = _varint(buf, pos)
            value = (pos, pos + n)
            pos += n
        elif wire == 1:
            value = buf[pos:pos + 8]
            pos += 8
        elif wire == 5:
            value = buf[pos:pos + 4]
            pos += 4
        else:
            raise ValueError(f"unsupported protobuf wire type {wire}")
        yield field, wire, value


def _int_value(buf, start: int, end: int) -> Optional[int]:
    """An MVT Value as an integer, or None if it is not a whole number."""
    for field, wire, value in _fields(buf, start, end):
        if field == 4:                       # int64
            return value - (1 << 64) if value >= 1 << 63 else value
        if field == 5:                       # uint64
            return value
        if field == 6:                       # sint64, zigzag
            return (value >> 1) ^ -(value & 1)
        if field in (2, 3):                  # float, double
            x = struct.unpack("<f" if field == 2 else "<d", bytes(value))[0]
            return int(x) if x == int(x) else None
        if field == 1:                       # string
            text = bytes(buf[value[0]:value[1]]).decode()
            return int(text) if text.lstrip("-").isdigit() else None
    return None


def tile_feature_ids(data: bytes, id_field: str = ID_FIELD,
                     layer: Optional[str] = None) -> List[int]:
    """The *id_field* values of every feature in one decoded vector tile."""
    ids: List[int] = []
    for field, _, span in _fields(data):
        if field != 3:                       # Tile.layers
            continue
        name = None
        keys: List[str] = []
        values: List[Tuple[int, int]] = []
        features: List[Tuple[int, int]] = []
        for f, _, v in _fields(data, *span):
            if f == 1:
                name = bytes(data[v[0]:v[1]]).decode()
            elif f == 2:
                features.append(v)
            elif f == 3:
                keys.append(bytes(data[v[0]:v[1]]).decode())
            elif f == 4:
                values.append(v)
        if layer is not None and name != layer:
            continue
        try:
            key = keys.index(id_field)
        except ValueError:
            continue
        cache: Dict[int, Optional[int]] = {}
        for fs, fe in features:
            for f, wire, v in _fields(data, fs, fe):
                if f != 2 or wire != 2:      # Feature.tags, packed
                    continue
                pos, end = v
                while pos < end:
                    k, pos = _varint(data, pos)
                    val, pos = _varint(data, pos)
                    if k == key:
                        if val not in cache:
                            cache[val] = _int_value(data, *values[val])
                        if cache[val] is not None:
                            ids.append(cache[val])
                        pos = end
    return ids


def _ids_of(args) -> np.ndarray:
    """Worker: the distinct ids in a batch of tiles of one local archive."""
    source, compression, batch, id_field, layer = args
    ids: List[int] = []
    with open(source, "rb") as f:
        for _, offset, length in batch:
            f.seek(offset)
            blob = f.read(length)
            ids.extend(tile_feature_ids(gzip.decompress(blob) if compression == 2 else blob,
                                        id_field, layer))
    return np.unique(np.asarray(ids, dtype=np.int64))


def pmtiles_feature_ids(source: str, zoom: int, id_field: str = ID_FIELD,
                        layer: Optional[str] = None, workers: Optional[int] = None) -> np.ndarray:
    """The distinct *id_field* values in the tiles of *source* at *zoom*.

    A local archive is read by *workers* processes (default: the pod's CPUs);
    a remote one tile by tile with range requests.
    """
    compression, entries = tile_entries(source, [zoom])
    if not entries:
        return np.empty(0, dtype=np.int64)
    if os.path.exists(source):
        if workers is None:
            from ..raster.cog import _cgroup_cpu_count
            workers = _cgroup_cpu_count() or 1
        n = max(1, min(int(workers), len(entries)))
        size = -(-len(entries) // (n * 8))
        batches = [(source, compression, entries[i:i + size], id_field, layer)
                   for i in range(0, len(entries), size)]
        if n == 1:
            parts = [_ids_of(b) for b in batches]
        else:
            with ProcessPoolExecutor(n) as pool:
                parts = list(pool.map(_ids_of, batches))
        return np.unique(np.concatenate(parts))
    ids: List[int] = []
    for _, offset, length in entries:
        blob = _read_range(source, offset, length)
        ids.extend(tile_feature_ids(gzip.decompress(blob) if compression == 2 else blob,
                                    id_field, layer))
    return np.unique(np.asarray(ids, dtype=np.int64))


# --- The check ------------------------------------------------------------------

def check_features(pmtiles: str, parquet: str, zooms: Sequence[int],
                   enforce: Sequence[int] = (), min_area_m2: float = DEFAULT_MIN_AREA_M2,
                   id_field: str = ID_FIELD, layer: Optional[str] = None,
                   workers: Optional[int] = None, con=None, verbose: bool = True) -> Dict[int, dict]:
    """Compare the features at each of *zooms* with the rows of *parquet*.

    Returns ``{zoom: {"rows", "found", "missing", "failing"}}``, where
    ``failing`` counts the missing features that fail an enforced zoom:
    every missing point or line, and every missing polygon of *min_area_m2*
    or more. Raises ``SystemExit`` if any zoom in *enforce* has one.
    """
    import pyarrow as pa
    from .h3_tiling import find_geometry_column, setup_duckdb_connection
    from ..storage.s3 import configure_s3_credentials

    if con is None:
        con = setup_duckdb_connection()
        configure_s3_credentials(con)
    con.execute(f"CREATE OR REPLACE TEMP VIEW _src AS SELECT * FROM read_parquet('{parquet}')").fetchall()
    geom = find_geometry_column(con, "_src")
    fid = '"' + id_field.replace('"', '""') + '"'
    # fetchall, not fetchone: DuckDB 2.0 refuses further work on a connection
    # whose last result was not read to the end.
    rows = con.execute("SELECT count(*) FROM _src").fetchall()[0][0]
    report: Dict[int, dict] = {}
    failed = []
    for zoom in sorted(set(zooms) | set(enforce)):
        ids = pmtiles_feature_ids(pmtiles, zoom, id_field, layer, workers)
        con.register("_tile_ids", pa.table({"id": ids}))
        missing = con.execute(f"""
            SELECT s.{fid} AS id, ST_GeometryType(s."{geom}")::VARCHAR AS kind,
                   CASE WHEN ST_Dimension(s."{geom}") = 2
                        THEN ST_Area_Spheroid(s."{geom}") END AS m2
            FROM _src s ANTI JOIN _tile_ids t ON s.{fid} = t.id
            ORDER BY m2 DESC NULLS FIRST, id""").fetchall()
        con.unregister("_tile_ids")
        failing = [m for m in missing if m[2] is None or m[2] >= min_area_m2]
        report[zoom] = {"rows": rows, "found": rows - len(missing),
                        "missing": len(missing), "failing": len(failing)}
        if verbose:
            role = "enforced" if zoom in enforce else "reported"
            print(f"z{zoom} ({role}): {rows - len(missing):,} of {rows:,} features in the tiles; "
                  f"{len(missing):,} missing, {len(failing):,} of them not slivers "
                  f"under {min_area_m2:g} m2")
            for fid_value, kind, m2 in missing[:_LISTED]:
                size = f"{m2:.3f} m2" if m2 is not None else "no area"
                print(f"  missing {id_field} {fid_value}: {kind}, {size}")
            if len(missing) > _LISTED:
                print(f"  ... and {len(missing) - _LISTED:,} more")
        if zoom in enforce and failing:
            failed.append(zoom)
    if failed:
        raise SystemExit(f"✗ The tiles at z{', z'.join(map(str, failed))} miss features "
                         f"that are not slivers; not publishing (#416).")
    return report
