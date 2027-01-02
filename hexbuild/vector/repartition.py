"""
Repartition vector datasets by H3 resolution 0 cells.

Consolidates chunked processing outputs into h0-partitioned format
for efficient spatial querying.
"""

import math
import os
import re
import shutil
import subprocess
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

import duckdb
from hexbuild.duckdb_memory import memory_bytes, to_duckdb_memory_limit
from hexbuild.hex_checks import assert_h3_columns_unsigned
from hexbuild.storage.s3 import configure_s3_credentials
from ..provenance import kv_metadata_sql
from .chunk_plan import TERMINATION_LOG
from .geoparquet import covering_columns

# Rows sorted at once when ordering one h0 partition (#339). A 50M-row range
# at memory_limit 40GiB kept scratch in single-digit GB on the 700M-row PAD-US
# combined partition (35 attributes). The default scales that ratio to the
# memory limit, so a smaller pod sorts smaller ranges; without a limit, or
# above 40GiB, it is 50M.
DEFAULT_SORT_RANGE_ROWS = 50_000_000

# The most part pods to plan: the house limit on a Job's completions.
MAX_PARTS = 200
SORT_RANGE_BYTES_PER_ROW = (40 * 2 ** 30) // DEFAULT_SORT_RANGE_ROWS


def default_sort_range_rows(memory_limit) -> int:
    """Rows to sort at once under DuckDB *memory_limit* (#339)."""
    limit = memory_bytes(memory_limit)
    if limit is None:
        return DEFAULT_SORT_RANGE_ROWS
    return max(1, min(DEFAULT_SORT_RANGE_ROWS, limit // SORT_RANGE_BYTES_PER_ROW))


# DuckDB threads when the pod's cpu is unknown: the hex step's fallback worker
# count for the same situation (raster/cog.py, #195).
UNKNOWN_CPU_THREADS = 8


def repartition_threads(con) -> int:
    """DuckDB threads for this pod: its cpu request, else at most 8 (#339)."""
    from hexbuild.h3_chunks import _cpu_request
    cpus = _cpu_request()
    if cpus:
        threads = max(1, math.ceil(cpus))
        source = "the pod's cpu"
    else:
        threads = min(UNKNOWN_CPU_THREADS,
                      int(con.execute("SELECT current_setting('threads')").fetchone()[0]))
        source = "pod cpu unknown; set CNG_POD_CPU"
    print(f"Setting DuckDB threads={threads} ({source})")
    return threads


def _sql_literal(value) -> str:
    """An id range bound as SQL: numbers as is, anything else quoted."""
    if isinstance(value, (int, float)):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def _connect(memory_limit: str = None):
    """(DuckDB connection bounded to this pod, its effective memory limit)."""
    con = duckdb.connect()
    configure_s3_credentials(con)
    con.execute('SET preserve_insertion_order=false')  # saves RAM
    requested_limit = memory_limit or os.environ.get('DUCKDB_MEMORY_LIMIT')
    if requested_limit:
        # DuckDB rejects the Kubernetes spelling of a memory quantity, and this
        # value usually arrives from a manifest (issue #217).
        effective_limit = to_duckdb_memory_limit(requested_limit)
        suffix = "" if effective_limit == requested_limit else f" (from {requested_limit})"
        print(f"Setting DuckDB memory_limit={effective_limit}{suffix}")
        con.execute(f"SET memory_limit='{effective_limit}'")
    else:
        effective_limit = None
    # DuckDB counts the host's cores, not the pod's: 48 threads in a 4-cpu pod.
    # Every thread holds its own sort and join buffers, so under a small
    # memory_limit the same COPY passes or runs out of memory by chance; at
    # the pod's own count it passes (measured on the #339 MRE at
    # memory_limit 3GiB). NRP enforces no cpu quota, so the generated manifest
    # states the request as CNG_POD_CPU; with neither, at most
    # UNKNOWN_CPU_THREADS.
    con.execute(f"SET threads={repartition_threads(con)}")
    con.execute('SET http_timeout=1200')
    con.execute('SET http_retries=30')
    con.execute('SET arrow_large_buffer_size=true')
    return con, effective_limit


class _Chunks:
    """What the steps need to know about the chunks: the id and finest H3
    columns, and the query that joins one id range of one h0 to its attributes."""

    def __init__(self, id_col, finest_h, join_sql, geom_col):
        self.id_col = id_col
        self.finest_h = finest_h
        self.join_sql = join_sql
        self.geom_col = geom_col


def _describe_chunks(con, chunks_dir: str, source_parquet: str = None) -> _Chunks:
    # Read chunks (sparse format: ID_column, h10, h9, h8, h0)
    try:
        chunk_cols = [row[0] for row in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{chunks_dir}/*.parquet')"
        ).fetchall()]
    except Exception as e:
        raise RuntimeError(
            f"No parquet files found in chunks directory '{chunks_dir}'. "
            f"The hex job may have produced no output (all cells empty?). "
            f"Original error: {e}"
        ) from e

    # Identify ID column in chunks
    # Prioritize _cng_fid (standard from convert_to_parquet), then _fid (fallback), then other non-h3 columns
    chunk_id_col = None
    priority_ids = ['_cng_fid', '_fid']

    # First check for priority IDs
    for priority_id in priority_ids:
        if priority_id in chunk_cols:
            chunk_id_col = priority_id
            break

    # If no priority ID found, look for any non-h3 column
    if not chunk_id_col:
        for col in chunk_cols:
            if not col.startswith('h') or not col[1:].isdigit():
                chunk_id_col = col
                break

    if not chunk_id_col:
        raise ValueError(f"Could not identify ID column in chunks. Columns: {chunk_cols}")

    print(f"Chunks ID column: {chunk_id_col}")

    # Finest H3 column in the chunks: within a feature, rows are ordered by it
    h_cols = [c for c in chunk_cols if c.startswith('h') and c[1:].isdigit()]
    finest_h = max(h_cols, key=lambda c: int(c[1:]))

    geom_col = None

    # If source parquet provided, join back all attributes (except geometry)
    if source_parquet:
        print(f'Joining attributes from {source_parquet}...')

        desc = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{source_parquet}')").fetchdf()
        source_cols = desc['column_name'].tolist()

        # Use helper to find geometry column (case-insensitive or by GEOMETRY type)
        col_lower_map = {col.lower(): col for col in source_cols}
        col_types = dict(zip(desc['column_name'], desc['column_type']))
        for name in ['geometry', 'geom', 'shape']:
            if name in col_lower_map:
                geom_col = col_lower_map[name]
                break
        if not geom_col:
            for col, typ in col_types.items():
                if typ.upper().startswith('GEOMETRY'):
                    geom_col = col
                    break

        # Verify the chunk ID column exists in source
        if chunk_id_col not in source_cols:
            raise ValueError(f"Chunk ID column '{chunk_id_col}' not found in source parquet. Source columns: {source_cols}")

        # Select all columns except geometry, and except the GeoParquet bbox
        # covering column (#340), which describes the geometry and leaves with it
        covering = set(covering_columns(con, source_parquet))
        attr_cols = [c for c in source_cols if c != geom_col and c not in covering]

        print(f'  Joining on column: {chunk_id_col}')
        print(f'  Adding {len(attr_cols) - 1} attribute columns')

        # A view of just the attribute columns: the hex output carries no geometry
        quoted = ', '.join(f'"{c}"' for c in attr_cols)
        con.execute(f"CREATE OR REPLACE VIEW _source_attrs AS SELECT {quoted} FROM read_parquet('{source_parquet}')")
        join_sql = (
            f"SELECT s.*, c.* EXCLUDE (\"{chunk_id_col}\")"
            f" FROM read_parquet('{chunks_dir}/*.parquet') c"
            f" INNER JOIN _source_attrs s ON c.\"{chunk_id_col}\" = s.\"{chunk_id_col}\""
            f" WHERE c.h0 = {{h0}}"
            f" AND c.\"{chunk_id_col}\" BETWEEN {{lo}} AND {{hi}}"
            f" AND s.\"{chunk_id_col}\" BETWEEN {{lo}} AND {{hi}}"
        )
    else:
        print('No source parquet provided, proceeding without attribute join')
        join_sql = (
            f"SELECT * FROM read_parquet('{chunks_dir}/*.parquet') WHERE h0 = {{h0}}"
            f" AND \"{chunk_id_col}\" BETWEEN {{lo}} AND {{hi}}"
        )
    return _Chunks(chunk_id_col, finest_h, join_sql, geom_col)


def _check_complete(con, chunks_dir: str, source_parquet: str, chunk_id_col: str,
                    geom_col: Optional[str]) -> None:
    # Completeness guard (issue #170): the k8s hex Job is an indexed Job of
    # `max-completions` chunks of `chunk-size` rows, so it only ever covers
    # the first `max-completions × chunk-size` features. When the generator
    # could not count the source up front it falls back to a default cap
    # (e.g. 200k), and every downstream presence check still passes even
    # though features past the cap were silently never hexed — only a
    # post-build COUNT(DISTINCT id) catches it. Assert here, at the pipeline's
    # natural endpoint (we hold both the hex output and the source), that
    # every source feature with a non-null geometry made it into the hex. A
    # shortfall is fatal: it turns silent data loss into a failed run.
    #
    # Null-geometry features are excluded because they legitimately produce
    # no H3 cell (issue #169). Set CNG_SKIP_COMPLETENESS_CHECK=1 to bypass
    # (e.g. a build with known-degenerate geometries that drop to 0 cells).
    if os.environ.get('CNG_SKIP_COMPLETENESS_CHECK') in ('1', 'true', 'True'):
        return
    geom_filter = f' WHERE "{geom_col}" IS NOT NULL' if geom_col else ''
    source_features = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{source_parquet}'){geom_filter}"
    ).fetchone()[0]
    hexed_features = con.execute(
        f'SELECT COUNT(DISTINCT "{chunk_id_col}")'
        f" FROM read_parquet('{chunks_dir}/*.parquet')"
    ).fetchone()[0]
    geom_note = ' with non-null geometry' if geom_col else ''
    print(
        f'  Completeness check: {hexed_features:,} of {source_features:,} '
        f'source features{geom_note} present in hex output'
    )
    if hexed_features < source_features:
        missing = source_features - hexed_features
        raise RuntimeError(
            f"Hex output is incomplete: {hexed_features:,} of "
            f"{source_features:,} source features{geom_note} were hexed "
            f"({missing:,} missing). Likely causes, most likely first:\n"
            f"  1. A hex index failed or never ran: check the hex Job's "
            f"failedIndexes (`kubectl get job <name>-hex -o "
            f"jsonpath='{{.status.failedIndexes}}'`) and re-run those "
            f"indexes (#258).\n"
            f"  2. The fan-out was too small for the source: completions × "
            f"chunk size < {source_features:,} (issue #170). Re-run the hex "
            f"step with a larger --max-completions.\n"
            f"  3. Genuinely degenerate geometry that produces 0 H3 cells: "
            f"set CNG_SKIP_COMPLETENESS_CHECK=1 to proceed.\n"
            f"Chunks left in place at '{chunks_dir}' for inspection."
        )


def _plan_ranges(con, chunks_dir: str, chunk_id_col: str, range_rows: int) -> None:
    """Plan the sort into the table ``_ranges`` (h0, rid, lo, hi, n)."""
    # Plan each h0 partition as contiguous id ranges of about sort_range_rows
    # rows (#339). One COPY ... ORDER BY over a whole partition makes DuckDB
    # sort every joined row, attributes included, before writing any of them,
    # so its scratch grew with the partition's row count: 700M rows of PAD-US
    # combined spilled past 200Gi for a 1.4 GB file. Sorted range by range and
    # streamed in order, the file is the same, rows and order, and scratch
    # tracks one range. Each feature goes to the range its first row falls
    # in, so a feature's rows are never split between ranges and a range holds
    # at most the budget plus the rest of its last feature.
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _ranges AS
        WITH per_id AS (
            SELECT h0, "{chunk_id_col}" AS id, count(*) AS n
            FROM read_parquet('{chunks_dir}/*.parquet') GROUP BY ALL),
        ranged AS (
            SELECT h0, id, n,
                   sum(n) OVER (PARTITION BY h0 ORDER BY id
                                ROWS UNBOUNDED PRECEDING) - n AS first_row
            FROM per_id)
        -- A feature belongs to the range its first row falls in.
        SELECT h0, first_row // {range_rows} AS rid, min(id) AS lo, max(id) AS hi,
               sum(n)::BIGINT AS n
        FROM ranged
        GROUP BY h0, rid ORDER BY h0, rid
    """)
    if not con.execute("SELECT count(*) FROM _ranges").fetchone()[0]:
        raise RuntimeError(
            f"No parquet files found in chunks directory '{chunks_dir}'. "
            f"The hex job may have produced no output (all cells empty?)."
        )


LOCAL_DIR = '/tmp/hex'


def _rclone_path(url: str) -> str:
    """*url* (s3://bucket/key) as rclone names it."""
    return f"nrp:{url[len('s3://'):].rstrip('/')}"


def _publish(local_dir: str, dest_dir: str) -> None:
    """Copy the files in *local_dir* to *dest_dir* (s3:// or local), then
    remove the local copy."""
    if dest_dir.startswith('s3://'):
        subprocess.run(
            ['rclone', 'copy', local_dir, f'{_rclone_path(dest_dir)}/',
             '--transfers', '32',
             '--s3-upload-concurrency', '16',
             '--s3-chunk-size', '64M'],
            check=True,
        )
    else:
        shutil.copytree(local_dir, dest_dir, dirs_exist_ok=True)
    shutil.rmtree(local_dir)


def _join_files(con, files: List[str], local_file: str, stamp: str) -> None:
    """Write *files* one after another into *local_file*. They hold disjoint,
    ascending id ranges, so read back in list order, with insertion order kept,
    they are the sorted partition."""
    file_list = ', '.join(f"'{f}'" for f in files)
    con.execute('SET preserve_insertion_order=true')
    try:
        con.execute(
            f"COPY (SELECT * FROM read_parquet([{file_list}], hive_partitioning=false))"
            f" TO '{local_file}'"
            f" (FORMAT PARQUET, COMPRESSION ZSTD{stamp})"
        )
    finally:
        con.execute('SET preserve_insertion_order=false')


def _count(con, path: str) -> int:
    return con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]


def _write_sorted(con, chunks: "_Chunks", chunks_dir: str, h0: int, ranges: list,
                  local_file: str, stamp: str) -> int:
    """Join and sort *ranges* of partition *h0* into *local_file*, check its
    rows, and return them."""
    chunk_id_col = chunks.id_col

    def ordered(lo, hi):
        # ORDER BY the row id within each h0 partition (issue #103) so parquet
        # row-group zonemaps can prune by feature identity: a plain
        # `WHERE _cng_fid IN (...)` then skips the partitions/row-groups whose
        # [min,max] excludes the targets instead of scanning every row. Convert
        # numbers _cng_fid in Hilbert order (issue #276), so the same order
        # also groups rows by location; ordering each feature's cells by the
        # finest H3 column keeps them compact and their attributes compress.
        # Wrap in a subquery so ORDER BY references the unambiguous output
        # column (the join exposes the id on both sides).
        lo, hi = _sql_literal(lo), _sql_literal(hi)
        return (f"SELECT * FROM ({chunks.join_sql.format(h0=h0, lo=lo, hi=hi)})"
                f" ORDER BY \"{chunk_id_col}\", \"{chunks.finest_h}\"")

    expected = sum(n for _, _, n in ranges)
    if len(ranges) == 1:
        (lo, hi, _), = ranges
        con.execute(
            f"COPY ({ordered(lo, hi)}) TO '{local_file}'"
            f" (FORMAT PARQUET, COMPRESSION ZSTD{stamp})"
        )
    else:
        print(f'  h0={h0}: {expected:,} rows, sorted in {len(ranges)} id ranges')
        # No '=' in this path: DuckDB would read it as a hive key and add
        # a column to the partition.
        sorted_dir = os.path.join(LOCAL_DIR, f'_ranges_{h0}')
        os.makedirs(sorted_dir, exist_ok=True)
        range_files = []
        for i, (lo, hi, _) in enumerate(ranges):
            range_file = os.path.join(sorted_dir, f'range_{i:05d}.parquet')
            con.execute(f"COPY ({ordered(lo, hi)}) TO '{range_file}'"
                        f" (FORMAT PARQUET, COMPRESSION ZSTD)")
            range_files.append(range_file)
        _join_files(con, range_files, local_file, stamp)
        shutil.rmtree(sorted_dir)

    # Every row the plan counted is in the file, before anything is
    # uploaded: a join that dropped rows would otherwise publish a short
    # partition with a clean exit.
    written = _count(con, local_file)
    if written != expected:
        raise RuntimeError(
            f"h0={h0}: wrote {written:,} rows, but the chunks hold {expected:,}. "
            f"More rows means '{chunk_id_col}' is not unique in the source "
            f"parquet; fewer means chunk ids are missing from it. Chunks "
            f"left in place at '{chunks_dir}'.")
    return written


def _write_partitions(con, chunks_dir: str, output_dir: str, chunks: _Chunks,
                      partitions: Dict[int, list], range_rows: int,
                      plan_id: Optional[str] = None) -> None:
    """Sort, check and publish each h0 partition in *partitions*, one at a time.

    With *plan_id*, each file records the plan it was written for, which is how
    a restarted part knows it is done (see `_published`)."""
    print(f'Writing {len(partitions)} h0 partitions one at a time (bounded memory, '
          f'at most ~{range_rows:,} rows sorted at once)...')
    for h0, ranges in partitions.items():
        started = time.monotonic()
        stamp = kv_metadata_sql({PLAN_KEY: plan_id} if plan_id else None)
        local_partition = os.path.join(LOCAL_DIR, f'h0={h0}')
        os.makedirs(local_partition, exist_ok=True)
        written = _write_sorted(con, chunks, chunks_dir, h0, ranges,
                                os.path.join(local_partition, 'data_0.parquet'), stamp)
        _publish(local_partition, f"{output_dir.rstrip('/')}/h0={h0}")
        print(f'  h0={h0} done: {written:,} rows in {time.monotonic() - started:,.0f} s')

    print('Cleaning up local directory...')
    shutil.rmtree(LOCAL_DIR, ignore_errors=True)


def _partitions(con, relation: str, where: str = "true") -> Dict[int, list]:
    """{h0: [(lo, hi, rows), ...] in id order} of the h0 partitions planned
    whole, from a planned ranges table."""
    partitions = {}
    for h0, lo, hi, n in con.execute(
            f"SELECT h0, lo, hi, n FROM {relation} WHERE {where} ORDER BY h0, rid").fetchall():
        partitions.setdefault(h0, []).append((lo, hi, n))
    return partitions


# A partition over the pod budget is written in pieces, each of whole id ranges,
# which the join step puts together (#442). Plans number the pieces of a
# partition from 0; a partition written whole has this piece number.
WHOLE = -1


def _plan_relation(con, plan_url: str) -> str:
    """The plan as SQL. One from before partitions were divided has no piece
    column: every partition in it is whole."""
    plan = f"read_parquet('{plan_url}')"
    columns = [c[0] for c in con.execute(f"DESCRIBE SELECT * FROM {plan}").fetchall()]
    return plan if "piece" in columns else f"(SELECT *, {WHOLE} AS piece FROM {plan})"


def _pieces(con, relation: str, where: str = "true") -> Dict[Tuple[int, int], list]:
    """{(h0, piece): [(lo, hi, rows), ...] in id order} of the divided partitions."""
    pieces = {}
    for h0, piece, lo, hi, n in con.execute(
            f"SELECT h0, piece, lo, hi, n FROM {relation} WHERE {where}"
            f" AND piece <> {WHOLE} ORDER BY h0, rid").fetchall():
        pieces.setdefault((h0, piece), []).append((lo, hi, n))
    return pieces


def _piece_url(chunks_dir: str, plan_id: str, h0: int, piece: int) -> str:
    """Where a piece waits for the join: under the chunks, which are removed
    only once every partition is published, and below the level that is read as
    hex output. The plan id keeps pieces of another plan out."""
    return f"{chunks_dir.rstrip('/')}/_repartition/{plan_id}/{h0}/piece_{piece:05d}.parquet"


def divide_partition(ranges: List[int], pod_rows: int) -> List[int]:
    """The piece each of a partition's id *ranges* (their rows, in order) goes
    to, so that a piece has at most *pod_rows* rows (#442). A range is never
    divided: it ends between two features, and one feature of 90M rows sorts
    within a pod's memory."""
    pieces, piece, filled = [], 0, 0
    for n in ranges:
        if filled and filled + n > pod_rows:
            piece, filled = piece + 1, 0
        pieces.append(piece)
        filled += n
    return pieces


# The key that ties a published partition to the plan it was written for.
PLAN_KEY = "repartition_plan"


def _plan_id(con, url: str) -> Optional[str]:
    """The plan id in a parquet file's metadata: a plan's own, or the one a
    partition was written for. None for a file from before plans had one."""
    row = con.execute(f"SELECT value::VARCHAR FROM parquet_kv_metadata('{url}')"
                      f" WHERE key::VARCHAR = '{PLAN_KEY}'").fetchone()
    return row[0] if row else None


def _published_files(con, output_dir: str) -> Dict[int, str]:
    """{h0: path} of the partitions in *output_dir*, whoever wrote them."""
    hex_glob = f"{output_dir.rstrip('/')}/h0=*/data_0.parquet"
    return {int(re.search(r"h0=(\d+)/data_0\.parquet$", path).group(1)): path
            for (path,) in con.execute(f"SELECT file FROM glob('{hex_glob}')").fetchall()}


def _published(con, output_dir: str, partitions: Dict[int, list],
               plan_id: Optional[str]) -> List[int]:
    """The h0s of *partitions* already written for this plan, all rows present.

    The plan id is what makes this safe: a file left by an earlier build can
    have the same number of rows and different data.
    """
    if not plan_id:
        return []
    files = _published_files(con, output_dir)
    return [h0 for h0, ranges in partitions.items()
            if h0 in files and _plan_id(con, files[h0]) == plan_id
            and con.execute(f"SELECT count(*) FROM read_parquet('{files[h0]}')").fetchone()[0]
            == sum(n for _, _, n in ranges)]


def pack_partitions(rows: Dict[Any, int], pod_rows: int) -> List[list]:
    """Group h0 partitions, or pieces of them, into pods of at most *pod_rows*
    rows (#442).

    None is divided here, so one larger than *pod_rows* gets a pod to itself.
    Smaller ones share, first fit from the largest down: a pod per cell
    would cost more in scheduling than a cell of a few thousand rows takes.
    """
    pods, room = [], []
    for h0, n in sorted(rows.items(), key=lambda kv: (-kv[1], kv[0])):
        for i, left in enumerate(room):
            if n <= left:
                pods[i].append(h0)
                room[i] -= n
                break
        else:
            pods.append([h0])
            room.append(pod_rows - n)
    return pods


def _plan_pods(con, partitions: Dict[int, list], pod_rows: int, divide: bool) -> Tuple[int, int]:
    """Assign every range in ``_ranges`` to a pod, in the table ``_pods`` (h0,
    rid, piece, part). Returns (pods, partitions that are divided)."""
    rids = {}
    for h0, rid in con.execute("SELECT h0, rid FROM _ranges ORDER BY h0, rid").fetchall():
        rids.setdefault(h0, []).append(rid)
    units, piece_of, divided = {}, [], 0
    for h0, ranges in partitions.items():
        rows = [n for _, _, n in ranges]
        pieces = divide_partition(rows, pod_rows) if divide else [0]
        if pieces[-1] == 0:
            pieces = [WHOLE] * len(rows)
        else:
            divided += 1
        for rid, piece, n in zip(rids[h0], pieces, rows):
            units[h0, piece] = units.get((h0, piece), 0) + n
            piece_of.append((h0, rid, piece))
    pods = pack_partitions(units, pod_rows)
    part_of = {unit: i for i, pod in enumerate(pods) for unit in pod}
    con.execute("CREATE OR REPLACE TEMP TABLE _pods (h0 UBIGINT, rid BIGINT, piece INTEGER, part INTEGER)")
    con.executemany("INSERT INTO _pods VALUES (?, ?, ?, ?)",
                    [(h0, rid, piece, part_of[h0, piece]) for h0, rid, piece in piece_of])
    return len(pods), divided


def _write_plan(con, plan_url: str) -> None:
    """Write ``_ranges`` with the pod and piece each belongs to, as parquet, so
    the id bounds keep the type of the id column."""
    if not plan_url.startswith("s3://"):
        os.makedirs(os.path.dirname(plan_url) or ".", exist_ok=True)
    con.execute(f"COPY (SELECT p.part, p.piece, r.* FROM _ranges r"
                f" JOIN _pods p ON r.h0 = p.h0 AND r.rid = p.rid"
                f" ORDER BY part, h0, r.rid) TO '{plan_url}'"
                f" (FORMAT PARQUET, KV_METADATA {{{PLAN_KEY}: '{uuid.uuid4().hex}'}})")


def _report_parts(parts: int, termination_log: Optional[str], joins: int = 0) -> None:
    """Tell the workflow how many part pods to run, 0 when none are needed, and
    how many partitions the join step then puts together.
    Written last, so it never reports work that is not done or a plan that
    does not exist."""
    if termination_log and os.path.exists(termination_log):
        try:
            with open(termination_log, "w") as f:
                f.write(f"parts={parts}" + (f" joins={joins}" if joins else "") + "\n")
        except OSError:
            pass


def repartition_by_h0(
    chunks_dir: str,
    output_dir: str,
    source_parquet: str = None,
    cleanup: bool = True,
    memory_limit: str = None,
    sort_range_rows: int = None,
    usage_out: str = None,
    shape: dict = None,
    plan_url: str = None,
    pod_rows: int = None,
    termination_log: Optional[str] = TERMINATION_LOG,
    divide: bool = False,
) -> int:
    """
    Repartition chunks by h0 for efficient spatial querying.
    Joins back attribute columns from source parquet (without geometry).

    Args:
        chunks_dir: S3 URL or local path to chunks directory
        output_dir: S3 URL or local path to output directory
        source_parquet: S3 URL to original parquet (for joining attributes)
        cleanup: Whether to remove chunks directory after repartitioning
        memory_limit: DuckDB memory limit (e.g. '27GiB'). Falls back to
            DUCKDB_MEMORY_LIMIT env var. If neither is set, DuckDB auto-detects
            (which may ignore container cgroup limits).
        sort_range_rows: Most rows sorted at once (default: the
            CNG_SORT_RANGE_ROWS env var, else default_sort_range_rows of the
            memory limit, 50M rows per 40GiB and at most 50M). A
            larger h0 partition is sorted in contiguous id ranges of about this
            many rows, which are then streamed in order into its one file, so
            scratch space tracks the range rather than the partition (#339).
        usage_out: Write the hex pods' measured resource use, and memory
            fitted against the plan's estimated cells, to this JSON file
            (local or s3://) before the chunks and their markers are removed
            (#382). Nothing is written when no chunk recorded its use.
        shape: The build parameters that use is valid for, recorded with it.
        plan_url: Where to write the plan if the work is divided among pods
            (#442). None always does everything here.
        pod_rows: Divide the work when it is more than this many rows: write
            *plan_url* and stop, for `repartition_part` and
            `finish_repartition` to carry on. Defaults to the
            CNG_REPARTITION_POD_ROWS env var, which the workflow orchestrator
            sets; without it, as when the manifest is applied by hand or
            submitted to Armada, everything is done here.
        termination_log: Where the number of parts is reported to Kubernetes.
        divide: Divide an h0 partition of more than *pod_rows* rows among
            pods as well, for `join_partition` to put together (#442). Only
            for a caller that runs the join: without it such a partition has
            a pod to itself.

    Returns:
        The number of parts planned, or 0 when everything was done here.
    """
    print(f"Repartitioning chunks from {chunks_dir} to {output_dir}")
    con, effective_limit = _connect(memory_limit)
    chunks = _describe_chunks(con, chunks_dir, source_parquet)
    if source_parquet:
        _check_complete(con, chunks_dir, source_parquet, chunks.id_col, chunks.geom_col)

    range_rows = int(sort_range_rows or os.environ.get('CNG_SORT_RANGE_ROWS')
                     or default_sort_range_rows(effective_limit))
    if range_rows < 1:
        raise ValueError(f"sort_range_rows must be positive, got {range_rows}")
    _plan_ranges(con, chunks_dir, chunks.id_col, range_rows)
    partitions = _partitions(con, "_ranges")

    if pod_rows is None:
        pod_rows = int(os.environ.get('CNG_REPARTITION_POD_ROWS') or 0)
    if pod_rows < 0:
        raise ValueError(f"pod_rows must not be negative, got {pod_rows}")
    if plan_url and pod_rows:
        rows = {h0: sum(n for _, _, n in ranges) for h0, ranges in partitions.items()}
        total = sum(rows.values())
        # Two pods at least half full for every budget's worth of rows is the
        # most packing leaves, so this keeps the Job within its completions.
        budget = max(pod_rows, math.ceil(2 * total / MAX_PARTS)) if divide else pod_rows
        parts, joins = _plan_pods(con, partitions, budget, divide)
        if parts > 1:
            _write_plan(con, plan_url)
            print(f"Planned {len(rows)} h0 partitions, {total:,} rows, as "
                  f"{parts} parts of at most ~{budget:,} rows (largest partition: "
                  f"{max(rows.values()):,} rows; {joins} divided): {plan_url}")
            print("No hex is written yet. The part pods write the partitions, "
                  + ("the join step puts the divided ones together, " if joins else "")
                  + "then the finish step checks them and removes the chunks.")
            _report_parts(parts, termination_log, joins)
            return parts

    _write_partitions(con, chunks_dir, output_dir, chunks, partitions, range_rows)
    _finish(con, chunks_dir, output_dir, cleanup, usage_out, shape)
    _report_parts(0, termination_log)
    return 0


def repartition_part(
    chunks_dir: str,
    output_dir: str,
    plan_url: str,
    part: int,
    source_parquet: str = None,
    memory_limit: str = None,
) -> None:
    """Write the h0 partitions of one part of a plan (#442).

    A part past the end of the plan is a surplus pod and does nothing. The
    chunks are left in place, so a part can be run again at any time before
    `finish_repartition`. Partitions it already published for this plan are
    skipped, so a preempted pod repeats at most the one it was writing.
    """
    con, _ = _connect(memory_limit)
    plan = _plan_relation(con, plan_url)
    mine = f"part = {int(part)}"
    partitions = _partitions(con, plan, f"{mine} AND piece = {WHOLE}")
    pieces = _pieces(con, plan, mine)
    planned = len(partitions) + len(pieces)
    if not planned:
        parts = con.execute(f"SELECT max(part) + 1 FROM {plan}").fetchone()[0]
        print(f"Part {part} is past the plan's {parts} parts: nothing to do.")
        return
    plan_id = _plan_id(con, plan_url)
    done = _published(con, output_dir, partitions, plan_id)
    done_pieces = _pieces_done(con, chunks_dir, plan_id, pieces)
    if done or done_pieces:
        print(f"Part {part}: {len(done) + len(done_pieces)} of {planned} h0 partitions were published "
              f"by an earlier attempt, skipping them: "
              f"{done + [f'{h0} piece {piece}' for h0, piece in done_pieces]}")
        partitions = {h0: ranges for h0, ranges in partitions.items() if h0 not in done}
        pieces = {unit: ranges for unit, ranges in pieces.items() if unit not in done_pieces}
        if not partitions and not pieces:
            return
    chunks = _describe_chunks(con, chunks_dir, source_parquet)
    print(f"Part {part}:")
    for (h0, piece), ranges in pieces.items():
        started = time.monotonic()
        url = _piece_url(chunks_dir, plan_id, h0, piece)
        # No '=' in this path, as for the ranges: the join reads the file back.
        local = os.path.join(LOCAL_DIR, f"_piece_{h0}")
        os.makedirs(local, exist_ok=True)
        written = _write_sorted(con, chunks, chunks_dir, h0, ranges,
                                os.path.join(local, os.path.basename(url)), "")
        _publish(local, os.path.dirname(url))
        print(f"  h0={h0} piece {piece} done: {written:,} rows in {time.monotonic() - started:,.0f} s")
    if partitions:
        largest = max(n for ranges in partitions.values() for _, _, n in ranges)
        _write_partitions(con, chunks_dir, output_dir, chunks, partitions, largest, plan_id)


def _pieces_done(con, chunks_dir: str, plan_id: str,
                 pieces: Dict[Tuple[int, int], list]) -> List[Tuple[int, int]]:
    """The units of *pieces* already written, all rows present. Their paths hold
    the plan id, so they cannot be from another build."""
    if not pieces:
        return []
    # With a wildcard: DuckDB returns an s3:// path without one as it is,
    # whether or not the file exists.
    pattern = f"{chunks_dir.rstrip('/')}/_repartition/{plan_id}/*/piece_*.parquet"
    files = {path for (path,) in con.execute(f"SELECT file FROM glob('{pattern}')").fetchall()}
    done = []
    for unit, ranges in pieces.items():
        url = _piece_url(chunks_dir, plan_id, *unit)
        if url in files and _count(con, url) == sum(n for _, _, n in ranges):
            done.append(unit)
    return done


def join_partition(
    chunks_dir: str,
    output_dir: str,
    plan_url: str,
    index: int,
    memory_limit: str = None,
) -> None:
    """Put one divided h0 partition together from its pieces and publish it (#442).

    *index* counts the plan's divided partitions in h0 order; one past the end
    does nothing. The pieces are sorted and disjoint, so nothing is sorted
    again, and the file is the one a single pod would have written.
    """
    con, _ = _connect(memory_limit)
    divided = {}
    for (h0, piece), ranges in _pieces(con, _plan_relation(con, plan_url)).items():
        divided.setdefault(h0, []).append((piece, ranges))
    if index >= len(divided):
        print(f"Join {index} is past the plan's {len(divided)} divided partitions: nothing to do.")
        return
    h0 = sorted(divided)[index]
    ranges = [r for _, piece_ranges in divided[h0] for r in piece_ranges]
    plan_id = _plan_id(con, plan_url)
    if _published(con, output_dir, {h0: ranges}, plan_id):
        print(f"h0={h0} was published by an earlier attempt: nothing to do.")
        return

    started = time.monotonic()
    units = {(h0, piece): piece_ranges for piece, piece_ranges in divided[h0]}
    missing = sorted(set(units) - set(_pieces_done(con, chunks_dir, plan_id, units)))
    if missing:
        raise RuntimeError(
            f"h0={h0}: {len(missing)} of {len(units)} pieces missing or short, the first at "
            f"'{_piece_url(chunks_dir, plan_id, *missing[0])}'. Run the parts again; they "
            f"skip what is done.")
    files = [_piece_url(chunks_dir, plan_id, *unit) for unit in units]
    local_partition = os.path.join(LOCAL_DIR, f'h0={h0}')
    os.makedirs(local_partition, exist_ok=True)
    local_file = os.path.join(local_partition, 'data_0.parquet')
    _join_files(con, files, local_file, kv_metadata_sql({PLAN_KEY: plan_id}))
    expected, written = sum(n for _, _, n in ranges), _count(con, local_file)
    if written != expected:
        raise RuntimeError(f"h0={h0}: joined {written:,} rows, but the plan has {expected:,}.")
    _publish(local_partition, f"{output_dir.rstrip('/')}/h0={h0}")
    print(f"h0={h0} done: {written:,} rows from {len(files)} pieces in "
          f"{time.monotonic() - started:,.0f} s")


def finish_repartition(
    chunks_dir: str,
    output_dir: str,
    plan_url: str,
    cleanup: bool = True,
    memory_limit: str = None,
    usage_out: str = None,
    shape: dict = None,
) -> None:
    """Check that every planned partition is published, then remove the chunks (#442).

    Each part checked its own files before uploading them. This reads the
    published footers back, since a part that never ran leaves a hole that
    nothing else would notice once the chunks are gone.
    """
    con, _ = _connect(memory_limit)
    expected = dict(con.execute(
        f"SELECT h0::UBIGINT, sum(n)::BIGINT FROM read_parquet('{plan_url}') GROUP BY h0").fetchall())
    plan_id = _plan_id(con, plan_url)
    published = _published_files(con, output_dir)
    missing = sorted(set(expected) - set(published))
    if missing:
        raise RuntimeError(
            f"{len(missing)} of {len(expected)} planned h0 partitions are missing from "
            f"'{output_dir}': {missing[:10]}. Re-run their parts, and the join if they are divided. Chunks left in place "
            f"at '{chunks_dir}'.")
    for h0, n in sorted(expected.items()):
        written = con.execute(
            f"SELECT count(*) FROM read_parquet('{published[h0]}')").fetchone()[0]
        if written != n:
            raise RuntimeError(
                f"h0={h0}: '{published[h0]}' has {written:,} rows, but the plan has "
                f"{n:,}. It may be left from an earlier build. Re-run its part. Chunks "
                f"left in place at '{chunks_dir}'.")
        # The same number of rows is not proof: a rebuild often has it.
        if plan_id and _plan_id(con, published[h0]) != plan_id:
            raise RuntimeError(
                f"h0={h0}: '{published[h0]}' was not written for this plan, so it is "
                f"left from an earlier build. Re-run its part, and the join if it is "
                f"divided. Chunks left in place at '{chunks_dir}'.")
    print(f"All {len(expected)} planned h0 partitions are published, "
          f"{sum(expected.values()):,} rows")
    _finish(con, chunks_dir, output_dir, cleanup, usage_out, shape)


def _finish(con, chunks_dir: str, output_dir: str, cleanup: bool,
            usage_out: str = None, shape: dict = None) -> None:
    """The steps over the whole output: column types, measured use, cleanup."""
    # Assert H3 index columns are UBIGINT through the consumer (hive glob) path,
    # before cleaning up the chunks. Raises on a non-UBIGINT h{N>=1} column
    # (issue #102), leaving chunks intact for debugging if it fails.
    hex_glob = f"{output_dir.rstrip('/')}/h0=*/data_0.parquet"
    print(f'Asserting H3 columns are UBIGINT via {hex_glob}...')
    assert_h3_columns_unsigned(lambda sql: con.execute(sql).fetchall(), hex_glob)

    print('✓ Repartitioning complete!')

    if usage_out:
        # After the published output is complete, before cleanup purges the
        # markers. A failure here is reported, never fatal: the data is done.
        try:
            from hexbuild.raster.merge import report_chunk_usage, write_usage_sidecar
            from .usage import fit_memory_to_cells
            summary = report_chunk_usage(chunks_dir, con, hex_workers=False)
            if summary:
                summary["memory_fit"] = fit_memory_to_cells(chunks_dir, con)
            write_usage_sidecar(summary, usage_out, shape=shape,
                                chunks_dir=chunks_dir, output_dir=output_dir)
        except Exception as e:
            print(f'⚠ Could not record the hex pods\' resource use: {e}')

    # Clean up chunks directory if requested
    if cleanup and chunks_dir.startswith('s3://'):
        print('Removing chunks directory from S3...')
        # Extract bucket and path from s3://bucket/path
        parts = chunks_dir.replace('s3://', '').split('/', 1)
        if len(parts) == 2:
            bucket, path = parts
            rclone_path = f'nrp:{bucket}/{path}'
        else:
            rclone_path = f'nrp:{parts[0]}'

        try:
            result = subprocess.run(
                ['rclone', 'purge', rclone_path],
                capture_output=True,
                text=True,
                timeout=300
            )
            if result.returncode == 0:
                print('✓ Chunks directory removed successfully')
            else:
                print(f'⚠ rclone cleanup warning: {result.stderr}')
        except Exception as e:
            print(f'⚠ Error during cleanup: {e}')

    print('✓ All done!')
