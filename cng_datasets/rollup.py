"""Coarse rollups of a hex layer (issue #391).

A hex partition holds one row per native cell (per feature, for a vector
layer), with its parent cells as columns. A query that joins at a coarser
resolution reads every native row and groups them itself: 66.8 M h8 rows
reduced to 1.38 M h6 cells for `ebsa-2023-high-seas`, about 5 s a query. A
rollup stores that reduction once, one row per (parent cell, group), and
measured queries ran 10-14x faster with identical results
(SchmidtDSE/geo-workflows#1128, whose `rollup.py` this generalises).

Two forms:

- **Coverage** (polygon and categorical layers): per (parent, group),
  ``n_h<native>`` the distinct native cells the group touches, ``covered_km2``
  the area of their union, and ``covered_share`` that area over the summed
  area of the parent's native children. Inside one native cell, the group's
  features combine by ``--cover-combine``: ``max`` of their cover fractions (a
  lower bound on the union, exact when features nest) or ``sum`` capped at 1
  (an upper bound, exact when they do not overlap). Without a fraction column
  a touched cell counts whole.
- **Sum** (numeric layers, ``--value-column``): per (parent, group), the sum of
  the value over native rows, NaN skipped, with ``n_h<native>`` the rows summed.

Groups are rows, not columns: ``--group-column`` gives one row per value of
that column, and each ``--union NAME=WHERE`` one row per cell for the records
matching WHERE. A union does not add across groups (overlapping features are
counted once), so combined groups are precomputed as their own rows. With
neither, there is one row per cell over the whole layer.

Each run rolls up one h0 partition and writes only its own output file,
``<output>/h0=<cell>/data_0.parquet``, so a retried or preempted index is safe.
"""

import json
import os
import re
from typing import Dict, List, Optional, Sequence, Tuple

import duckdb

from .storage.s3 import configure_s3_credentials

COVER_COMBINE = {"max": "MAX(f)", "sum": "LEAST(SUM(f), 1)"}

# The fraction columns a hex layer may carry: `cover_frac` from the vector
# overlap polyfill (#363), `frac` from raster class fractions.
FRACTION_COLUMNS = ("cover_frac", "frac")

# Most resolution levels between native and parent for which covered_share is
# divided by the exact summed area of the native children (7^4 = 2401 per
# parent). Past it the parent's own area is used, which differs by a few parts
# per million at high latitude, and the share is capped at 1.
EXACT_SHARE_LEVELS = 4

LABEL_COLUMN = "rollup_group"

# DuckDB types as the STAC table extension names them.
_STAC_TYPES = {"UBIGINT": "uint64", "BIGINT": "int64", "INTEGER": "int32",
               "DOUBLE": "double", "FLOAT": "float", "VARCHAR": "string", "BOOLEAN": "boolean"}


def _stac_type(name: str, duckdb_type: str) -> str:
    # h0 is the hive partition key, which readers get back signed whatever the
    # file holds (see hex_checks.assert_h3_columns_unsigned).
    if name == "h0":
        return "int64"
    return _STAC_TYPES.get(duckdb_type, duckdb_type.lower())


def parse_unions(values: Optional[Sequence[str]]) -> List[Tuple[str, str]]:
    """``NAME=WHERE`` strings to (name, where) pairs."""
    out = []
    for value in values or []:
        name, sep, where = value.partition("=")
        name, where = name.strip(), where.strip()
        if not sep or not name or not where:
            raise ValueError(f"--union {value!r}: expected NAME=WHERE, e.g. All=TRUE")
        out.append((name, where))
    names = [n for n, _ in out]
    if len(set(names)) != len(names):
        raise ValueError(f"--union names repeat: {names}")
    return out


def h0_cells(con) -> List[int]:
    """The 122 resolution-0 cells, in the order rollup indices count them."""
    return sorted(int(r[0]) for r in con.execute(
        "SELECT unnest(h3_get_res0_cells())::UBIGINT").fetchall())


def _connect(memory_limit: Optional[str]) -> duckdb.DuckDBPyConnection:
    from .duckdb_memory import to_duckdb_memory_limit
    from .vector.h3_tiling import setup_duckdb_connection
    # Loads h3, and sets threads and memory from the pod (#339, #255).
    con = setup_duckdb_connection(extensions=[])
    configure_s3_credentials(con)
    con.execute("SET preserve_insertion_order=false")
    limit = memory_limit or os.environ.get("DUCKDB_MEMORY_LIMIT")
    if limit:
        con.execute(f"SET memory_limit='{to_duckdb_memory_limit(limit)}'")
    return con


def _exists(con, path: str) -> bool:
    # glob() of a literal remote path can return it even when it is absent, so
    # the file is opened instead.
    try:
        con.execute(f"SELECT 1 FROM parquet_schema('{path}') LIMIT 1").fetchall()
        return True
    except duckdb.Error:
        return False


def native_resolution(columns: Sequence[str]) -> int:
    res = [int(c[1:]) for c in columns if re.fullmatch(r"h\d+", c)]
    if not res:
        raise ValueError(f"no h<resolution> column among {list(columns)}")
    return max(res)


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _label_sql(label: Optional[str], value_sql: Optional[str]) -> str:
    return f"{value_sql}::VARCHAR AS {_quote(label)}, " if label else ""


def rollup_partition(
    hex_dir: str,
    output_dir: str,
    resolution: int,
    h0: int,
    group_column: Optional[str] = None,
    unions: Optional[Sequence[Tuple[str, str]]] = None,
    where: Optional[str] = None,
    value_column: Optional[str] = None,
    fraction_column: Optional[str] = "auto",
    cover_combine: str = "max",
    label_column: str = LABEL_COLUMN,
    con: Optional[duckdb.DuckDBPyConnection] = None,
    memory_limit: Optional[str] = None,
) -> Optional[dict]:
    """Roll up the hex partition ``<hex_dir>/h0=<h0>/data_0.parquet`` to
    *resolution* and write ``<output_dir>/h0=<h0>/data_0.parquet``.

    Returns a summary (rows written, the output's columns, native resolution),
    or None when the partition does not exist or has no rows to roll up.
    """
    if cover_combine not in COVER_COMBINE:
        raise ValueError(f"cover_combine must be one of {sorted(COVER_COMBINE)}")
    unions = list(unions or [])
    own = con is None
    if own:
        con = _connect(memory_limit)
    try:
        return _rollup(con, hex_dir, output_dir, int(resolution), int(h0), group_column,
                       unions, where, value_column, fraction_column, cover_combine,
                       label_column)
    finally:
        if own:
            con.close()


def _rollup(con, hex_dir, output_dir, res, h0, group_column, unions, where, value_column,
            fraction_column, cover_combine, label_column):
    src = f"{hex_dir.rstrip('/')}/h0={h0}/data_0.parquet"
    if not _exists(con, src):
        print(f"h0={h0}: no hex partition at {src}; nothing to roll up")
        return None
    columns = [r[0] for r in con.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{src}')").fetchall()]
    native = native_resolution(columns)
    if not 1 <= res < native:
        raise ValueError(f"rollup resolution {res} must be from 1 to below the native "
                         f"resolution {native}")
    nat, par = f"h{native}", f"h{res}"
    parent_expr = _quote(par) if par in columns else f"h3_cell_to_parent({nat}, {res})"
    for name, what in ((group_column, "--group-column"), (value_column, "--value-column")):
        if name and name not in columns:
            raise ValueError(f"{what} {name!r} is not a column of {src}: {columns}")
    if fraction_column == "auto":
        fraction_column = next((c for c in FRACTION_COLUMNS if c in columns), None)
    elif fraction_column and fraction_column not in columns:
        raise ValueError(f"--fraction-column {fraction_column!r} is not a column of {src}")
    if value_column:
        fraction_column = None      # a sum adds values; fractions are for coverage

    # Each requested row family: (label value SQL or None, filter).
    families: List[Tuple[Optional[str], str]] = []
    if group_column:
        families.append((_quote(group_column), f"{_quote(group_column)} IS NOT NULL"))
    families += [(f"'{n.replace(chr(39), chr(39) * 2)}'", f"({w})") for n, w in unions]
    labelled = bool(families)
    if not families:
        families = [(None, "TRUE")]
    label = label_column if labelled else None

    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW src AS
        SELECT * FROM read_parquet('{src}') WHERE {where or 'TRUE'}
    """)
    n_src = con.execute("SELECT count(*) FROM src").fetchone()[0]
    if n_src == 0:
        print(f"h0={h0}: no rows{' match --where' if where else ''}; nothing to write")
        return None

    if value_column:
        sql = _sum_sql(families, label, nat, par, parent_expr, value_column, h0)
    else:
        sql = _coverage_sql(families, label, nat, par, parent_expr, fraction_column,
                            COVER_COMBINE[cover_combine], h0)
    con.execute(f"CREATE OR REPLACE TEMP TABLE r0 AS {sql}")
    if not value_column:
        _add_share(con, nat, par, native - res)
    else:
        con.execute("CREATE OR REPLACE TEMP TABLE r AS SELECT * FROM r0")
    _check(con, families, nat, value_column)

    out = f"{output_dir.rstrip('/')}/h0={h0}/data_0.parquet"
    if not out.startswith(("s3://", "http://", "https://")):
        os.makedirs(os.path.dirname(out), exist_ok=True)
    from .provenance import kv_metadata_sql
    order = ", ".join(([_quote(label)] if label else []) + [_quote(par)])
    con.execute(f"CREATE OR REPLACE TEMP VIEW out AS SELECT * EXCLUDE (_fam) FROM r")
    con.execute(f"COPY (SELECT * FROM out ORDER BY {order}) TO '{out}' "
                f"(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000{kv_metadata_sql()})")
    rows = con.execute("SELECT count(*) FROM out").fetchone()[0]
    out_cols = [(r[0], r[1]) for r in con.execute("DESCRIBE out").fetchall()]
    print(f"h0={h0}: {n_src:,} {nat} rows rolled up to {rows:,} {par} rows in {out}")
    return dict(rows=rows, output=out, native_resolution=native, columns=out_cols,
                fraction_column=fraction_column, label_column=label)


def _coverage_sql(families, label, nat, par, parent_expr, frac, combine, h0) -> str:
    f = f"{_quote(frac)}::DOUBLE" if frac else "1.0"
    parts = []
    for i, (lab_sql, filt) in enumerate(families):
        e_sel = f", {lab_sql} AS e" if lab_sql else ""
        e_grp = ", e" if lab_sql else ""
        parts.append(f"""
            SELECT p::UBIGINT AS {_quote(par)}, {_label_sql(label, 'e' if lab_sql else None)}
                   COUNT(*)::INTEGER AS n_{nat},
                   SUM(fc * h3_cell_area(c, 'km^2')) AS covered_km2,
                   {h0}::UBIGINT AS h0, {i} AS _fam
            FROM (SELECT c, p{e_grp}, {combine} AS fc
                  FROM (SELECT {nat} AS c, {parent_expr} AS p, {f} AS f{e_sel}
                        FROM src WHERE {filt})
                  GROUP BY c, p{e_grp})
            GROUP BY p{e_grp}""")
    return " UNION ALL ".join(parts)


def _sum_sql(families, label, nat, par, parent_expr, value, h0) -> str:
    v = _quote(value)
    parts = []
    for i, (lab_sql, filt) in enumerate(families):
        e_sel = f", {lab_sql} AS e" if lab_sql else ""
        e_grp = ", e" if lab_sql else ""
        parts.append(f"""
            SELECT p::UBIGINT AS {_quote(par)}, {_label_sql(label, 'e' if lab_sql else None)}
                   SUM(v) AS {v}, COUNT(*)::INTEGER AS n_{nat}, {h0}::UBIGINT AS h0, {i} AS _fam
            FROM (SELECT {parent_expr} AS p, {v} AS v{e_sel} FROM src
                  WHERE ({filt}) AND {v} IS NOT NULL AND NOT isnan({v}::DOUBLE))
            GROUP BY p{e_grp}""")
    return " UNION ALL ".join(parts)


def _add_share(con, nat, par, levels):
    """covered_share = covered_km2 / the summed area of the parent's native
    children. The children's areas add up to the parent's only to a few parts
    per million at high latitude, so dividing by the parent's own area would let
    a fully covered cell exceed 1."""
    native = int(nat[1:])
    if levels <= EXACT_SHARE_LEVELS:
        area = f"""(SELECT p, SUM(h3_cell_area(k, 'km^2')) AS a
                    FROM (SELECT p, unnest(h3_cell_to_children(p, {native})) AS k
                          FROM (SELECT DISTINCT {_quote(par)} AS p FROM r0))
                    GROUP BY p)"""
        share = "t.covered_km2 / ca.a"
    else:
        area = f"(SELECT DISTINCT {_quote(par)} AS p, h3_cell_area({_quote(par)}, 'km^2') AS a FROM r0)"
        share = "LEAST(t.covered_km2 / ca.a, 1.0)"
    cols = [r[0] for r in con.execute("DESCRIBE r0").fetchall()]
    sel = ", ".join(f"{share} AS covered_share, t.h0" if c == "h0" else f"t.{_quote(c)}"
                    for c in cols)
    con.execute(f"""CREATE OR REPLACE TEMP TABLE r AS
        SELECT {sel} FROM r0 t JOIN {area} ca ON ca.p = t.{_quote(par)}""")


def _check(con, families, nat, value_column):
    """Fail rather than publish a rollup that does not add up: each family of
    rows must hold exactly its records' native cells, or sum to their total."""
    for i, (lab_sql, filt) in enumerate(families):
        if value_column:
            v = _quote(value_column)
            got = con.execute(f"SELECT COALESCE(SUM({v}), 0) FROM r WHERE _fam = {i}").fetchone()[0]
            want = con.execute(
                f"SELECT COALESCE(SUM({v}), 0) FROM src WHERE ({filt}) AND {v} IS NOT NULL "
                f"AND NOT isnan({v}::DOUBLE)").fetchone()[0]
            if abs(got - want) > 1e-9 * max(1.0, abs(want)):
                raise AssertionError(f"rollup sum {got} != source sum {want} ({filt})")
            continue
        got = con.execute(f"SELECT COALESCE(SUM(n_{nat}), 0) FROM r WHERE _fam = {i}").fetchone()[0]
        key = f"{nat}, {lab_sql}" if lab_sql else nat
        want = con.execute(f"SELECT count(DISTINCT ({key})) FROM src WHERE {filt}").fetchone()[0]
        if got != want:
            raise AssertionError(f"rollup counts {got} {nat} cells, the source {want} ({filt})")
    if not value_column:
        bad = con.execute("SELECT count(*) FROM r WHERE NOT (covered_share >= 0 "
                          "AND covered_share <= 1 + 1e-9)").fetchone()[0]
        if bad:
            raise AssertionError(f"{bad} rollup rows have covered_share outside [0, 1]")


def stac_asset(summary: dict, output_dir: str, resolution: int, public_base: str,
               value_column: Optional[str] = None, unions=None,
               group_column: Optional[str] = None, cover_combine: str = "max") -> dict:
    """A STAC asset describing the rollup, for a collection author to copy in."""
    native = summary["native_resolution"]
    par, nat = f"h{resolution}", f"h{native}"
    key = output_dir.split("://", 1)[-1].rstrip("/")
    glob = f"{key}/h0=*/data_0.parquet"
    label = summary.get("label_column")
    per = 7 ** (native - resolution)
    if value_column:
        what = (f"the sum of {value_column} over the resolution {native} cells inside each "
                f"resolution {resolution} cell, NaN skipped, with n_{nat} the cells summed")
        example = (f"SELECT SUM(r.{value_column})\nFROM read_parquet('s3://{glob}') r\n"
                   f"SEMI JOIN <your {par} cells> m ON r.{par} = m.{par} AND r.h0 = m.h0")
    else:
        frac = summary.get("fraction_column")
        what = (f"per resolution {resolution} cell, n_{nat} the resolution {native} cells "
                f"touched (of about {per}), covered_km2 the area covered"
                + (f" using {frac}, overlapping features combined by {cover_combine}"
                   if frac else ", a touched cell counting whole")
                + ", and covered_share that area over the cell's")
        example = (f"SELECT SUM(r.covered_km2)\nFROM read_parquet('s3://{glob}') r\n"
                   f"SEMI JOIN <your {par} cells> m ON r.{par} = m.{par} AND r.h0 = m.h0")
    groups = ""
    if label:
        names = [n for n, _ in unions or []]
        groups = (f" One row per cell and {label}: "
                  + (f"each value of {group_column}" if group_column else "")
                  + (" and " if group_column and names else "")
                  + (f"the combined groups {', '.join(names)}" if names else "")
                  + f". Groups overlap, so filter to one {label} before adding rows up.")
        example += f"\nWHERE r.{label} = '<group>'"
    return {
        "href": f"{public_base.rstrip('/')}/{glob}",
        "type": "application/vnd.apache.parquet",
        "title": f"Rollup to H3 resolution {resolution}",
        "roles": ["data"],
        "description": (f"Summarised to H3 resolution {resolution} from the resolution "
                        f"{native} hex asset: {what}.{groups} Partitioned by h0.\n\n"
                        f"```sql\n{example}\n```"),
        "h3:native_resolution": resolution,
        "h3:parent_resolutions": [0],
        "table:storage_options": {"partitioning": "h0"},
        "table:columns": [{"name": n, "type": _stac_type(n, t)} for n, t in summary["columns"]],
    }


def write_stac_asset(asset: dict, path: str) -> None:
    body = json.dumps(asset, indent=2) + "\n"
    if path.startswith("s3://"):
        from .storage.checksums import _split_s3, s3_client
        bucket, key = _split_s3(path)
        s3_client().put_object(Bucket=bucket, Key=key, Body=body.encode(),
                               ContentType="application/json")
    else:
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(path, "w") as f:
            f.write(body)
    print(f"Wrote the STAC asset to {path}")


def rollup_name(resolution: int, hex_name: str = "hex") -> str:
    """The rollup's directory beside *hex_name*: ``rollup-h6`` beside ``hex``,
    ``rollup-h6-fractions`` beside ``hex-fractions``."""
    return hex_name.replace("hex", f"rollup-h{int(resolution)}", 1)


def rollup_paths(dataset_url: str, resolution: int, hex_name: str = "hex") -> Tuple[str, str]:
    """(output prefix, STAC asset sidecar) of a rollup of *dataset_url*."""
    base = f"{dataset_url.rstrip('/')}/{rollup_name(resolution, hex_name)}"
    return base, f"{base}.stac-asset.json"


def run_rollup(
    dataset_url: str,
    resolutions: Sequence[int],
    hex_name: str = "hex",
    index: Optional[int] = None,
    h0: Optional[int] = None,
    public_base: Optional[str] = None,
    memory_limit: Optional[str] = None,
    **options,
) -> Dict[int, Optional[dict]]:
    """Roll up one h0 partition to each of *resolutions*.

    The partition is *h0*, or the *index*-th of the 122 resolution-0 cells, so
    an indexed Job of 122 completions covers every partition whatever the
    layer's extent; an index whose partition does not exist exits cleanly.
    The partition is read from ``<dataset_url>/<hex_name>/``, and each
    resolution writes ``<dataset_url>/rollup-h<r>/h0=<h0>/data_0.parquet`` and
    its STAC asset ``<dataset_url>/rollup-h<r>.stac-asset.json``.
    """
    hex_dir = f"{dataset_url.rstrip('/')}/{hex_name}"
    con = _connect(memory_limit)
    try:
        if h0 is None:
            if index is None:
                raise ValueError("give h0 or index")
            cells = h0_cells(con)
            if not 0 <= index < len(cells):
                raise ValueError(f"index {index} is outside the {len(cells)} h0 cells")
            h0 = cells[index]
        if public_base is None:
            host = os.environ.get("AWS_PUBLIC_ENDPOINT", "s3-west.nrp-nautilus.io")
            public_base = host if "://" in host else f"https://{host}"
        out = {}
        for res in resolutions:
            output_dir, sidecar = rollup_paths(dataset_url, res, hex_name)
            summary = rollup_partition(hex_dir, output_dir, res, h0, con=con, **options)
            out[res] = summary
            if summary:
                # Every pod that wrote a partition writes the same document, so
                # it exists however the fan-out's partitions fall.
                write_stac_asset(stac_asset(
                    summary, output_dir, res, public_base,
                    value_column=options.get("value_column"), unions=options.get("unions"),
                    group_column=options.get("group_column"),
                    cover_combine=options.get("cover_combine", "max")), sidecar)
        return out
    finally:
        con.close()
