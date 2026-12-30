"""Measured resource use of a vector hex fan-out (issue #382).

Each vector hex pod records a marker (``record_vector_chunk_usage``) with the
same usage columns raster chunks record, plus its plan figures. Repartition
summarises them into ``<dataset>.usage.json`` before it purges the chunks:
the summary raster builds write, and a line fitted to memory against the
plan's estimated cells. The fit is a calibration point, not yet a size: one
build is not enough to know how the slope moves with polyfill mode,
resolution and geometry, and #308 defers sizing builds automatically until
measured suggestions have been checked against real builds.
"""

from typing import Optional

# Fewest chunks with both an estimate and a measured peak worth fitting a line to.
MIN_FIT_CHUNKS = 3


def fit_memory_to_cells(chunks_dir: str, con) -> Optional[dict]:
    """Least-squares memory = baseline + slope × estimated cells, over the
    chunks whose markers carry both. Anonymous memory when every such chunk
    sampled it, as ``report_chunk_usage`` does, else ``memory.peak``.

    Returns None when fewer than MIN_FIT_CHUNKS chunks qualify, or the markers
    cannot be read (a build without a plan has no estimates).
    """
    glob = f"{chunks_dir.rstrip('/')}/_manifest/chunk-*.parquet"
    try:
        n, n_anon = con.execute(f"""
            SELECT count(*), count(anon_peak_bytes)
            FROM read_parquet('{glob}', union_by_name = true)
            WHERE est_cells IS NOT NULL AND peak_bytes IS NOT NULL
        """).fetchone()
        if n < MIN_FIT_CHUNKS:
            return None
        y = "anon_peak_bytes" if n_anon == n else "peak_bytes"
        row = con.execute(f"""
            SELECT regr_intercept({y}, est_cells), regr_slope({y}, est_cells),
                   regr_r2({y}, est_cells), max(est_cells), max({y}),
                   arg_max(est_cells, {y}), sum(cells_written) / sum(est_cells)
            FROM read_parquet('{glob}', union_by_name = true)
            WHERE est_cells IS NOT NULL AND peak_bytes IS NOT NULL
        """).fetchone()
    except Exception:
        return None
    intercept, slope, r2, max_est, max_peak, est_at_max_peak, written_ratio = row
    if slope is None:
        return None
    gib = 2 ** 30
    fit = dict(chunks=n, memory=("anonymous" if y == "anon_peak_bytes" else "memory.peak"),
               baseline_gib=intercept / gib, gib_per_million_cells=slope * 1e6 / gib,
               r2=r2, max_est_cells=max_est, max_peak_gib=max_peak / gib,
               est_cells_at_max_peak=est_at_max_peak,
               cells_written_per_estimated=written_ratio)
    print(f"  Memory against the plan's estimate, over {n} chunks: "
          f"{fit['baseline_gib']:.2f} GiB + {fit['gib_per_million_cells']:.3f} GiB "
          f"per million estimated cells (r² {r2 if r2 is not None else float('nan'):.2f}); "
          f"the largest chunk was estimated at {max_est:,.0f} cells")
    return fit
