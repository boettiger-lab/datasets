"""
Merge sub-h0 raster hex chunks back into one file per h0 partition.

Sub-h0 chunking (issue #173) makes the unit of work a res-N descendant of an
h0 base cell rather than the whole h0, which is what keeps a hex pod's peak
memory off the densest h0's cell count. The cost is that several pods now write
into the same ``h0={cell}/`` partition, and that partition's single-file layout
(``h0={cell}/data_0.parquet``) is published in STAC READMEs users copy literal
paths from. This step restores it: many ``part-{cell}.parquet`` in, one
``data_0.parquet`` out, so the shape of the published dataset does not depend on
how finely the build was chunked.

Merging is per h0 and streamed through DuckDB rather than concatenated in
memory, so it does not re-materialise the very thing sub-chunking avoided.
"""

import os
import shutil
import subprocess
from typing import List, Optional

from ..provenance import kv_metadata_sql

import duckdb
import yaml

from cng_datasets.duckdb_memory import to_duckdb_memory_limit
from cng_datasets.hex_checks import assert_h3_columns_unsigned
from cng_datasets.storage.rclone import rclone_remote
from cng_datasets.storage.s3 import configure_s3_credentials


def _rclone_dest(output_dir: str) -> Optional[str]:
    """Map an s3:// output dir to an rclone remote path, or None if local."""
    if not output_dir.startswith("s3://"):
        return None
    parts = output_dir.replace("s3://", "").split("/", 1)
    remote = rclone_remote()
    if len(parts) == 2:
        return f'{remote}:{parts[0]}/{parts[1].rstrip("/")}'
    return f"{remote}:{parts[0]}"


def find_missing_chunks(chunks_dir: str, expect_chunks: int, con=None) -> List[int]:
    """Which chunk indices of a fan-out never recorded completion.

    **Enumerated, not counted.** A count answers "48 of 49" and leaves you to
    find the one, which on a 4,000-chunk fan-out is the whole problem: 3,779 of
    3,780 reads as complete at a glance. The markers carry their own index, so
    the missing set is exactly `range(expect_chunks)` minus what completed.

    Reads only the marker objects, so it needs no access to Armada or to
    Kubernetes — which is what lets it run as an ordinary S3 client after a job
    set has finished, however it was submitted.
    """
    own_con = con is None
    if own_con:
        con = duckdb.connect()
        configure_s3_credentials(con)
    try:
        manifest_glob = f"{chunks_dir.rstrip('/')}/_manifest/chunk-*.parquet"
        try:
            rows = con.execute(
                f"SELECT DISTINCT chunk_index FROM read_parquet('{manifest_glob}')"
            ).fetchall()
        except Exception as e:
            raise RuntimeError(
                f"No completion markers found under '{manifest_glob}'. Either the hex "
                f"step did not run, or it predates completion markers — rerun the hex "
                f"step, or drop the expected-chunk count to proceed without the check."
            ) from e
        completed = {int(r[0]) for r in rows}
        unexpected = sorted(i for i in completed if i >= expect_chunks or i < 0)
        if unexpected:
            raise RuntimeError(
                f"Markers exist for chunk indices outside the expected range "
                f"0..{expect_chunks - 1}: {unexpected[:10]}. The chunks prefix was "
                f"written by a differently sized fan-out — chunk resolution or h0 "
                f"subset changed between the hex step and this one. Clear the prefix "
                f"and rerun rather than merging two fan-outs together."
            )
        return sorted(set(range(expect_chunks)) - completed)
    finally:
        if own_con:
            con.close()


def _assert_all_chunks_ran(con, chunks_dir: str, expect_chunks: int) -> None:
    """Fail unless every chunk of the fan-out recorded that it completed.

    Counting part files cannot answer this: a chunk that does not overlap the
    raster legitimately writes none, so a missing part is indistinguishable from
    a chunk that never ran. Each chunk therefore leaves a marker whether or not
    it produced data, and this compares markers against the fan-out the
    generator sized.

    Without the check a partly failed fan-out merges its survivors into a
    complete-looking dataset and then, with cleanup on, deletes the evidence.
    That is most likely on the Armada backend, whose jobs carry no retry budget
    (issue #183) and which is where a large fan-out is routed (issue #173).
    """
    missing = find_missing_chunks(chunks_dir, expect_chunks, con=con)
    if missing:
        shown = ",".join(str(i) for i in missing[:20])
        more = f" (+{len(missing) - 20} more)" if len(missing) > 20 else ""
        raise RuntimeError(
            f"Incomplete fan-out: {len(missing)} of {expect_chunks} chunks never "
            f"recorded completion. Merging now would publish a short dataset and, "
            f"with cleanup on, delete the chunks that show which are missing.\n"
            f"  Missing chunk indices: {shown}{more}\n"
            f"  Rerun exactly those, then merge again — re-running a chunk is "
            f"idempotent, so a partial rerun is safe.\n"
            f"  `cng-datasets gapfill` emits a job set for precisely these indices. "
            f"On the Armada backend a failed job stays failed (no retry budget "
            f"survives conversion), so this is a normal pipeline stage rather than "
            f"an exception."
        )
    print(f"✓ All {expect_chunks} chunks recorded completion")


def _every_chunk_ran_empty(con, chunks_dir: str) -> bool:
    """True when the markers exist and none of them says its chunk wrote data.

    A marker claiming data with no part beside it is a lost write, not an
    empty result, so it keeps the merge failing.
    """
    manifest_glob = f"{chunks_dir.rstrip('/')}/_manifest/chunk-*.parquet"
    try:
        (n, wrote), = con.execute(
            f"SELECT count(*), count(*) FILTER (WHERE wrote_data) "
            f"FROM read_parquet('{manifest_glob}')"
        ).fetchall()
    except Exception:
        return False
    return n > 0 and wrote == 0


# Headroom over the measured peak in the suggested memory request. Memory is
# sized tight because it is the inelastic dimension: it decides how many
# placement slots exist, and NRP refuses an Armada pod above 32Gi outright. The
# headroom covers a spike shorter than the sampling interval (#183).
_SUGGESTED_MEMORY_HEADROOM = 1.25


def report_chunk_usage(chunks_dir: str, con=None, hex_workers: bool = True) -> Optional[dict]:
    """Summarise the resources a fan-out's pods used against what they asked
    for, and suggest a size for the next build of the same shape (issue #183).

    Reads the usage columns of the completion markers (`pod_usage`). Memory is
    suggested from the largest peak with modest headroom, using anonymous
    memory where it was sampled, since page cache is reclaimed before anything
    is killed. Cpu is suggested from the mean of each pod's lifetime average,
    because a slice given fewer cores mostly just runs longer.

    *hex_workers* False leaves out the --hex-workers advice, for a vector
    fan-out, which has no worker pool (#382).

    Returns the summary, or None when no marker carries usage (an older build,
    or pods outside a bounded cgroup). Printing it is the point: the requests
    in a manifest tend to be inherited rather than measured, and this is the
    one place the measured figures for the whole fan-out meet.
    """
    import math

    own_con = con is None
    if own_con:
        con = duckdb.connect()
        configure_s3_credentials(con)
    manifest_glob = f"{chunks_dir.rstrip('/')}/_manifest/chunk-*.parquet"
    try:
        row = con.execute(f"""
            SELECT count(*), count(peak_bytes),
                   max(mem_limit_bytes), max(cpu_request),
                   max(peak_bytes), quantile_cont(peak_bytes, 0.95),
                   max(anon_peak_bytes), count(anon_peak_bytes),
                   avg(cpu_mean), quantile_cont(cpu_mean, 0.95), max(elapsed_s),
                   max(workers), min(workers)
            FROM read_parquet('{manifest_glob}', union_by_name = true)
        """).fetchone()
    except Exception:
        return None
    finally:
        if own_con:
            con.close()
    (n, measured, mem_limit, cpu_request, peak, peak_p95,
     anon_peak, n_anon, cpu_mean, cpu_p95, slowest, workers, min_workers) = row
    if not measured:
        return None

    gib = 2 ** 30
    basis = anon_peak if n_anon == measured and anon_peak else peak
    memory_gi = max(1, math.ceil(basis * _SUGGESTED_MEMORY_HEADROOM / gib))
    cpu = max(1, math.ceil(cpu_mean)) if cpu_mean else None
    summary = dict(chunks=n, measured=measured, mem_limit_bytes=mem_limit,
                   cpu_request=cpu_request, peak_bytes=peak, peak_p95_bytes=peak_p95,
                   anon_peak_bytes=anon_peak, anon_measured=n_anon,
                   cpu_mean=cpu_mean, cpu_p95=cpu_p95, slowest_s=slowest,
                   workers=workers, workers_uniform=bool(workers) and workers == min_workers,
                   suggested_memory=f"{memory_gi}Gi", suggested_cpu=cpu)

    asked = []
    if mem_limit:
        asked.append(f"{mem_limit / gib:g} GiB")
    if cpu_request:
        asked.append(f"{cpu_request:g} cpu")
    print(f"Resource use, measured on {measured} of {n} chunks"
          + (f" (requested {' × '.join(asked)} each)" if asked else "") + ":")
    anon = (f"; anonymous {anon_peak / gib:.2f} GiB" if anon_peak and n_anon == measured
            else "")
    print(f"  memory peak {peak / gib:.2f} GiB (95th percentile {peak_p95 / gib:.2f}){anon}")
    if cpu_mean is not None:
        print(f"  cpu {cpu_mean:.1f} cores on average over each pod's life "
              f"(95th percentile {cpu_p95:.1f}); slowest pod "
              + (f"{slowest / 60:.0f} min" if slowest >= 120 else f"{slowest:.0f} s"))
    flags = f"--hex-memory {memory_gi}Gi" + (f" --hex-cpu {cpu}" if cpu else "")
    if not hex_workers:
        print(f"  For the next build of this shape: {flags}")
    elif workers and workers == min_workers:
        # Pinned, because --hex-workers defaults to --hex-cpu, and the memory
        # measured here is what this many workers used.
        flags += f" --hex-workers {workers}"
        summary["suggested_workers"] = workers
        print(f"  For the next build of this shape: {flags}")
    else:
        print(f"  For the next build of this shape: {flags}, keeping --hex-workers "
              f"where it was (it defaults to --hex-cpu, and the memory measured "
              f"here depends on it).")
    if mem_limit and mem_limit > 2 * memory_gi * gib:
        print(f"  ⚠ The pods asked for {mem_limit / gib:g} GiB and needed at most "
              f"{basis / gib:.2f}. An oversized memory request costs placement: it "
              f"decides how many pods fit at once, and Armada refuses pods above 32Gi.")
    summary["suggested_flags"] = flags
    return summary


def write_usage_sidecar(summary: Optional[dict], usage_out: str,
                        shape: Optional[dict] = None, chunks_dir: Optional[str] = None,
                        output_dir: Optional[str] = None) -> Optional[dict]:
    """Keep a fan-out's measured resource use after its markers are gone (#369).

    The figures `report_chunk_usage` prints live only in the merge Job's log,
    which goes with the Job's TTL, and a verified merge purges the markers they
    came from. This writes them, with the build's shape, to a small JSON file
    beside the dataset and outside the hex tree, so a `hex/**` glob never reads
    it as data. It is the record #308 waits on: what a build used, set against
    what the next build of the same shape was given.

    Nothing is written when no marker carries usage. Returns the document.
    """
    import json
    from datetime import datetime, timezone

    from cng_datasets import __version__

    if not summary:
        return None
    doc = {
        "cng_datasets_version": __version__,
        "written": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "chunks_dir": chunks_dir,
        "output_dir": output_dir,
        "shape": shape or {},
        "usage": summary,
    }
    body = json.dumps(doc, indent=2) + "\n"
    if usage_out.startswith("s3://"):
        from cng_datasets.storage.checksums import _split_s3, s3_client
        bucket, key = _split_s3(usage_out)
        s3_client().put_object(Bucket=bucket, Key=key, Body=body.encode(),
                               ContentType="application/json")
    else:
        parent = os.path.dirname(usage_out)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(usage_out, "w") as f:
            f.write(body)
    print(f"Wrote measured resource use to {usage_out}")
    return doc


def merge_raster_chunks(
    chunks_dir: str,
    output_dir: str,
    cleanup: bool = True,
    memory_limit: Optional[str] = None,
    expect_chunks: Optional[int] = None,
    usage_out: Optional[str] = None,
    shape: Optional[dict] = None,
) -> int:
    """
    Consolidate ``chunks_dir/h0=*/part-*.parquet`` into ``output_dir/h0=*/data_0.parquet``.

    Args:
        chunks_dir: Where the sub-chunked hex step wrote its parts.
        output_dir: The published hex tree.
        cleanup: Remove the chunks prefix once the merge is verified.
        expect_chunks: The number of chunks the hex fan-out was sized for. When
            given, the merge refuses to run unless that many chunks recorded
            completion.
        memory_limit: DuckDB memory limit (e.g. '8GiB'). Falls back to
            DUCKDB_MEMORY_LIMIT. Unset lets DuckDB auto-detect, which may
            ignore the container's cgroup limit.
        usage_out: Where to write the fan-out's measured resource use, with
            *shape*, once the merge has succeeded and before the markers are
            purged (#369). Local path or s3://. Unset writes nothing.
        shape: The build parameters the measured use is valid for, recorded
            in the *usage_out* file.

    Returns:
        The number of h0 partitions written.
    """
    print(f"Merging raster hex chunks from {chunks_dir} to {output_dir}")

    con = duckdb.connect()
    configure_s3_credentials(con)
    con.execute("SET preserve_insertion_order=false")
    requested_limit = memory_limit or os.environ.get("DUCKDB_MEMORY_LIMIT")
    if requested_limit:
        # Normalised because the value reaching here has usually passed through
        # a Kubernetes manifest, and DuckDB rejects the k8s spelling of it
        # (issue #217): "16Gi" is a parser error, "16GiB" is not.
        effective_limit = to_duckdb_memory_limit(requested_limit)
        suffix = "" if effective_limit == requested_limit else f" (from {requested_limit})"
        print(f"Setting DuckDB memory_limit={effective_limit}{suffix}")
        con.execute(f"SET memory_limit='{effective_limit}'")
    con.execute("SET http_timeout=1200")
    con.execute("SET http_retries=30")

    # Reported first, so a fan-out that the checks below refuse still says what
    # its pods used (#183).
    usage = report_chunk_usage(chunks_dir, con=con)

    def keep_usage():
        # Only for a merge that succeeded, so the record describes a build that
        # published, and before the purge takes the markers it came from.
        # A failed write is reported, not raised: the dataset is already
        # published, and failing here would rerun the whole merge for a record.
        if usage_out:
            try:
                write_usage_sidecar(usage, usage_out, shape=shape,
                                    chunks_dir=chunks_dir, output_dir=output_dir)
            except Exception as e:
                print(f"⚠ Could not write measured resource use to {usage_out}: {e}")

    # Checked before anything is read or written, so an incomplete fan-out costs
    # nothing and leaves every chunk in place to inspect.
    if expect_chunks is not None:
        _assert_all_chunks_ran(con, chunks_dir, expect_chunks)

    parts_glob = f"{chunks_dir.rstrip('/')}/h0=*/part-*.parquet"

    # hive_partitioning exposes the h0= directory as a column, so the partition
    # each part belongs to is read from the path rather than assumed from the
    # data — a part whose rows were filtered down to nothing still lands in the
    # right partition, and a mis-filed part is visible rather than silently
    # merged into whatever its first row's h0 happens to be.
    no_parts = None
    try:
        h0_vals = con.execute(
            f"SELECT DISTINCT h0 FROM read_parquet('{parts_glob}', hive_partitioning=true) "
            "ORDER BY h0"
        ).fetchall()
    except Exception as e:
        h0_vals, no_parts = [], e

    if not h0_vals:
        # A fan-out over an h0 with no valid pixels completes correctly and
        # writes no parts (issue #299). That is only knowable when the markers
        # have already proven every chunk ran, and none of them claims data.
        if expect_chunks is not None and _every_chunk_ran_empty(con, chunks_dir):
            print(f"✓ All {expect_chunks} chunks ran and none held data: "
                  f"the result is empty, so no h0 partition was written")
            keep_usage()
            _cleanup_chunks(chunks_dir, cleanup)
            return 0
        raise RuntimeError(
            f"No parquet parts found under '{parts_glob}'. The sub-chunked hex "
            f"step may have produced no output, or wrote somewhere else."
        ) from no_parts

    print(f"Merging {len(h0_vals)} h0 partitions one at a time (bounded memory)...")

    local_dir = "/tmp/hex-merge"
    os.makedirs(local_dir, exist_ok=True)
    rclone_output = _rclone_dest(output_dir)

    written = 0
    for (h0,) in h0_vals:
        local_partition = os.path.join(local_dir, f"h0={h0}")
        os.makedirs(local_partition, exist_ok=True)
        local_file = os.path.join(local_partition, "data_0.parquet")

        # The parts' own columns, exactly: an unchunked build writes those, so
        # the merged file must too. Hive columns from the path are left out. The
        # parts' h0 column (present when 0 is among --parent-resolutions) is
        # kept; excluding the hive h0 used to drop it as well, since DuckDB
        # gives a path key precedence over a file column of the same name. A
        # year=<year>/ partition above the chunks (#172) must not become a
        # column inside its own files either.
        con.execute(
            f"COPY (SELECT * FROM "
            f"read_parquet('{chunks_dir.rstrip('/')}/h0={h0}/part-*.parquet', "
            f"hive_partitioning=false)) "
            f"TO '{local_file}' (FORMAT PARQUET, COMPRESSION ZSTD{kv_metadata_sql()})"
        )

        if rclone_output:
            subprocess.run(
                ["rclone", "copy", local_partition, f"{rclone_output}/h0={h0}/",
                 "--transfers", "32",
                 "--s3-upload-concurrency", "16",
                 "--s3-chunk-size", "64M"],
                check=True,
            )
        else:
            dest = os.path.join(output_dir.rstrip("/"), f"h0={h0}")
            shutil.copytree(local_partition, dest, dirs_exist_ok=True)

        shutil.rmtree(local_partition)
        written += 1
        print(f"  h0={h0} done")

    # Verify through the consumer's own glob before deleting anything, so a
    # failure leaves the chunks intact to debug (issue #102's UBIGINT check).
    hex_glob = f"{output_dir.rstrip('/')}/h0=*/data_0.parquet"
    print(f"Asserting H3 columns are UBIGINT via {hex_glob}...")
    assert_h3_columns_unsigned(lambda sql: con.execute(sql).fetchall(), hex_glob)

    shutil.rmtree(local_dir, ignore_errors=True)
    print(f"✓ Merged {written} h0 partitions")

    keep_usage()
    _cleanup_chunks(chunks_dir, cleanup)
    return written


def _cleanup_chunks(chunks_dir: str, cleanup: bool) -> None:
    if cleanup and chunks_dir.startswith("s3://"):
        print("Removing chunks prefix from S3...")
        dest = _rclone_dest(chunks_dir)
        if dest:
            subprocess.run(["rclone", "purge", dest], check=False)


def generate_gapfill(
    chunks_dir: str,
    expect_chunks: int,
    hex_manifest: str,
    output_path: str,
    queue: Optional[str] = None,
    job_set_id: Optional[str] = None,
    priority_class: Optional[str] = None,
    chunks_per_job: Optional[int] = None,
) -> List[int]:
    """
    Emit an Armada job set that re-runs exactly the chunks that never completed.

    Armada exposes no retry service on NRP — `armadactl get retry-policies`
    returns Unimplemented — and a preempted job is not rescheduled, so a
    transient fault leaves a permanently missing chunk. At an observed ~0.1%
    failure rate a few thousand units will lose one or two every run, which
    makes gap-fill a pipeline stage rather than an exception (issue #183).

    Gaps are found from the completion markers on S3, so this needs **no Armada
    and no Kubernetes access** — it runs as an ordinary S3 client after a job
    set has finished, whatever submitted it. Only re-submitting needs armadactl.

    The k8s backend does not need this: `backoffLimitPerIndex` retries a failed
    index in place, which is exactly the budget conversion cannot carry across.

    Args:
        chunks_dir: Where the hex step wrote its parts and markers.
        expect_chunks: Size of the fan-out a complete build has.
        hex_manifest: The generated `<name>-hex.yaml` the fan-out came from.
        output_path: Where to write the gap-fill job set.
        queue: Armada queue (default: the Job's namespace).
        job_set_id: Job set id (default: `<job name>-gapfill`).
        priority_class: Armada priority class for the re-run.
        chunks_per_job: Missing chunks each Armada job re-runs in turn (#393).
            None takes what the generator recorded on the hex manifest.

    Returns:
        The chunk indices the job set re-runs; empty when nothing is missing.
    """
    from cng_datasets.k8s.armada import k8s_indexed_job_to_armada, save_armada_yaml

    missing = find_missing_chunks(chunks_dir, expect_chunks)
    if not missing:
        print(f"✓ All {expect_chunks} chunks completed — nothing to gap-fill")
        return []

    with open(hex_manifest) as f:
        job_spec = yaml.safe_load(f)

    completions = job_spec.get("spec", {}).get("completions")
    if completions != expect_chunks:
        raise RuntimeError(
            f"{hex_manifest} declares {completions} completions but the expected "
            f"fan-out is {expect_chunks}. The manifest and the chunks prefix come "
            f"from different generations — re-running an index against the wrong "
            f"chunk list would process the wrong cell."
        )

    namespace = job_spec.get("metadata", {}).get("namespace", "default")
    name = job_spec.get("metadata", {}).get("name", "hex")
    armada_spec = k8s_indexed_job_to_armada(
        job_spec,
        queue=queue or namespace,
        job_set_id=job_set_id or f"{name}-gapfill",
        priority_class=priority_class,
        indices=missing,
        chunks_per_job=chunks_per_job,
    )
    save_armada_yaml(armada_spec, output_path)

    shown = ",".join(str(i) for i in missing[:20])
    more = f" (+{len(missing) - 20} more)" if len(missing) > 20 else ""
    print(f"\n⚠ {len(missing)} of {expect_chunks} chunks never completed")
    print(f"  Indices: {shown}{more}")
    print(f"  Wrote {output_path}: {len(armada_spec['jobs'])} Armada job(s). Submit with:")
    print(f"    armadactl submit {output_path}")
    print("  Then rerun the merge; re-running a chunk is idempotent.")
    return missing
