"""
Armada job generation utilities.

Converts standard Kubernetes Job specs to Armada submission format.
Armada is a multi-cluster batch job scheduler used on the NRP Nautilus cluster.
See: https://nrp.ai/documentation/userdocs/running/scheduling/
"""

import copy
import json
import os
import re
import yaml
from typing import Dict, Any, List, Optional
from pathlib import Path


# Jobs per Armada submission file. Each job carries a full pod spec, so one
# file per completion index grows past what one `armadactl submit` takes and
# what is reasonable to commit: 13,000 hex jobs made a 21 MB file (#373).
# Batches of this many share the step's job set, so they monitor as one.
ARMADA_BATCH_SIZE = 500

# Annotation on a generated indexed Job saying how many of its completion
# indices each Armada job runs in turn (#393). The generator sets it, and every
# converter of that Job reads it: the workflow's own conversion, `armada-hex`
# for a planned vector build, and `gapfill`.
CHUNKS_PER_JOB_ANNOTATION = "cng-datasets/armada-chunks-per-job"

# The shells a bundled container may use, as `<shell> -c <script>`.
_BUNDLE_SHELLS = {"bash", "sh", "/bin/bash", "/bin/sh", "/usr/bin/bash"}


# Armada priority classes available on NRP, keyed by the shorthand accepted
# by --armada-priority-class
ARMADA_PRIORITY_CLASSES = {
    "default": "armada-default",        # non-preemptible, priority 100
    "preemptible": "armada-preemptible", # preemptible, priority 50
    "high": "armada-high-priority",      # non-preemptible, priority 1000
}

# Non-preemptible. The converter reproduces the *shape* of the k8s job it reads
# — currently one Armada job per completion, same cpu/memory/runtime — so the
# units it emits are long-running. On NRP a preempted Armada job is not
# rescheduled (nrp.ai/documentation/userdocs/running/scheduling/; other servers,
# such as the lab's cirrus, do requeue — the profile's
# armada_requeues_preempted says which, #373) and the Job-level retry
# settings do not survive conversion, so preemptible is the wrong default until
# units are small enough that losing one is cheap (issue #183).
DEFAULT_ARMADA_PRIORITY_CLASS = "armada-default"

# Map from k8s priority classes to Armada equivalents.
#
# "opportunistic" is deliberately absent. It is preemptible on the k8s side, but
# an opportunistic pod is preempted and then *recreated by its Job controller*,
# whereas a preempted Armada job simply stops. Mapping it onto
# "armada-preemptible" preserves the preemption and drops the recovery, which is
# how a converted long job ends up with neither retries nor rescheduling. The
# closest behavioural equivalent — work that eventually finishes — is the
# non-preemptible default; pass priority_class explicitly to override (#183).
K8S_TO_ARMADA_PRIORITY: Dict[str, str] = {}

# Job-level retry settings that live outside the podSpec and so cannot survive
# conversion: Armada exposes no per-job equivalent (retries are a server-side
# setting), so these are dropped rather than remapped (issue #183).
K8S_JOB_LEVEL_RETRY_FIELDS = (
    "backoffLimit",
    "backoffLimitPerIndex",
    "maxFailedIndexes",
)


def resolve_armada_priority_class(value: Optional[str]) -> Optional[str]:
    """
    Resolve a user-supplied priority class to a literal Armada class name.

    Accepts the shorthands in ARMADA_PRIORITY_CLASSES ("default",
    "preemptible", "high") and passes any other non-empty string through
    unchanged, so cluster-specific classes stay usable.
    """
    if value is None or value == "":
        return None
    return ARMADA_PRIORITY_CLASSES.get(value, value)


def _warn_dropped_retry_settings(job_spec: Dict[str, Any], priority_class: str,
                                 requeues_preempted: bool = False):
    """
    Warn about k8s Job-level retry settings that conversion discards.

    `_extract_pod_spec` takes `spec.template.spec`, so everything set at Job
    level is left behind. Silently dropping the retry budget is worst when the
    converted job also lands at preemptible priority: multi-hour work, no
    retries, no rescheduling (issue #183).
    """
    spec = job_spec.get("spec", {})
    # A field set to 0 grants no retries, so dropping it loses nothing — only
    # warn when a real retry budget disappears.
    dropped = {
        field: spec[field]
        for field in K8S_JOB_LEVEL_RETRY_FIELDS
        if spec.get(field)
    }
    if not dropped:
        return

    settings = ", ".join(f"{k}={v}" for k, v in dropped.items())
    name = job_spec.get("metadata", {}).get("name", "job")
    message = (
        f"⚠ Dropping k8s Job-level retry settings when converting {name} to "
        f"Armada: {settings}.\n"
        f"  Armada has no per-job equivalent (retries are a server-side "
        f"setting), so a failed job stays failed."
    )
    if priority_class == ARMADA_PRIORITY_CLASSES["preemptible"] and not requeues_preempted:
        message += (
            "\n  This job is also preemptible, and preempted Armada jobs are "
            "not rescheduled — a preemption\n"
            "  loses the whole unit. Consider "
            "--armada-priority-class default for long-running units."
        )
    print(message)


def _extract_pod_spec(job_spec: Dict[str, Any]) -> Dict[str, Any]:
    """
    Extract the podSpec from a k8s Job spec.

    Strips fields that Armada doesn't use (priorityClassName is handled
    at the Armada job level, not in the podSpec).
    """
    pod_spec = copy.deepcopy(job_spec["spec"]["template"]["spec"])

    # Remove k8s-level priorityClassName (Armada uses its own)
    pod_spec.pop("priorityClassName", None)

    return pod_spec


def _map_priority_class(job_spec: Dict[str, Any], default: str = DEFAULT_ARMADA_PRIORITY_CLASS) -> str:
    """Map a k8s Job's priorityClassName to the Armada equivalent."""
    k8s_priority = job_spec.get("spec", {}).get("template", {}).get(
        "spec", {}
    ).get("priorityClassName", "")
    return K8S_TO_ARMADA_PRIORITY.get(k8s_priority, default)


def k8s_job_to_armada(
    job_spec: Dict[str, Any],
    queue: str,
    job_set_id: str,
    priority_class: Optional[str] = None,
    requeues_preempted: bool = False,
) -> Dict[str, Any]:
    """
    Convert a single-pod k8s Job spec to Armada submission format.

    Args:
        job_spec: Standard k8s batch/v1 Job spec dict
        queue: Armada queue (typically matches k8s namespace)
        job_set_id: Unique identifier for this job set
        priority_class: Armada priority class, either a literal name
            ("armada-default") or a shorthand ("default", "preemptible",
            "high"). Defaults to DEFAULT_ARMADA_PRIORITY_CLASS when None.
        requeues_preempted: Whether the Armada server requeues a preempted
            job. When it does, the warning that a preemption loses the unit is
            left out (#373).

    Returns:
        Armada submission dict ready for YAML serialization
    """
    priority_class = resolve_armada_priority_class(priority_class)
    if priority_class is None:
        priority_class = _map_priority_class(job_spec)
    _warn_dropped_retry_settings(job_spec, priority_class, requeues_preempted)

    namespace = job_spec["metadata"].get("namespace", queue)
    pod_spec = _extract_pod_spec(job_spec)

    return {
        "queue": queue,
        "jobSetId": job_set_id,
        "jobs": [{
            "namespace": namespace,
            "priorityClassName": priority_class,
            "podSpec": pod_spec,
        }],
    }


def k8s_indexed_job_to_armada(
    job_spec: Dict[str, Any],
    queue: str,
    job_set_id: str,
    priority_class: Optional[str] = None,
    indices: Optional[List[int]] = None,
    requeues_preempted: bool = False,
    warn: bool = True,
    chunks_per_job: Optional[int] = None,
) -> Dict[str, Any]:
    """
    Convert a k8s Indexed Job to multiple Armada jobs.

    Each indexed completion becomes a separate Armada job with
    ${JOB_COMPLETION_INDEX} replaced by the literal index value
    in all command/args strings.

    Args:
        job_spec: k8s Job spec with completionMode: Indexed
        queue: Armada queue
        job_set_id: Unique identifier for this job set
        priority_class: Armada priority class, either a literal name
            ("armada-default") or a shorthand ("default", "preemptible",
            "high"). Defaults to DEFAULT_ARMADA_PRIORITY_CLASS when None.
        indices: Expand only these completion indices instead of all of them.
            Armada exposes no retry service on NRP (`armadactl get
            retry-policies` returns Unimplemented) and a preempted job is not
            rescheduled, so re-running the handful of units that failed is a
            normal pipeline stage rather than an exception (issue #183).
        requeues_preempted: As for k8s_job_to_armada.
        warn: Print the dropped-retry warning. Off for all but the first of a
            step's batch files, so it is printed once.
        chunks_per_job: Completion indices each Armada job runs in turn
            (#393); None reads the Job's CHUNKS_PER_JOB_ANNOTATION, else 1.
            One job per index puts one short pod per chunk on the queue, and
            NRP rate-limits Armada pods (1 pod/s per queue) since a burst of
            ~29k short jobs overloaded its control plane.

    Returns:
        Armada submission dict with one job per bundle of completion indices
    """
    priority_class = resolve_armada_priority_class(priority_class)
    if priority_class is None:
        priority_class = _map_priority_class(job_spec)
    if warn:
        _warn_dropped_retry_settings(job_spec, priority_class, requeues_preempted)

    completions = job_spec["spec"]["completions"]
    namespace = job_spec["metadata"].get("namespace", queue)
    base_pod_spec = _extract_pod_spec(job_spec)

    if indices is None:
        expand = list(range(completions))
    else:
        out_of_range = [i for i in indices if not 0 <= i < completions]
        if out_of_range:
            raise ValueError(
                f"indices {out_of_range} are outside this Job's 0..{completions - 1} "
                f"completions. Re-running an index the Job never had would submit a "
                f"unit whose output belongs to no partition."
            )
        expand = sorted(set(indices))

    if chunks_per_job is None:
        chunks_per_job = job_chunks_per_job(job_spec)
    jobs = []
    for bundle in bundle_indices(expand, chunks_per_job):
        pod = copy.deepcopy(base_pod_spec)
        if len(bundle) == 1:
            _replace_completion_index(pod, bundle[0])
        else:
            _bundle_pod(pod, bundle)
        jobs.append({
            "namespace": namespace,
            "priorityClassName": priority_class,
            "podSpec": pod,
        })

    return {
        "queue": queue,
        "jobSetId": job_set_id,
        "jobs": jobs,
    }


def job_chunks_per_job(job_spec: Dict[str, Any]) -> int:
    """The chunks per Armada job the generator recorded on *job_spec*, else 1."""
    value = ((job_spec.get("metadata") or {}).get("annotations") or {}).get(
        CHUNKS_PER_JOB_ANNOTATION, 1)
    return check_chunks_per_job(int(value))


def check_chunks_per_job(k: int) -> int:
    if k < 1:
        raise ValueError(f"chunks per job must be at least 1, got {k}")
    return k


def bundle_indices(indices: List[int], chunks_per_job: int) -> List[List[int]]:
    """Consecutive runs of *chunks_per_job* indices, in order."""
    check_chunks_per_job(chunks_per_job)
    return [indices[i:i + chunks_per_job] for i in range(0, len(indices), chunks_per_job)]


def _bundle_pod(pod_spec: Dict[str, Any], indices: List[int]) -> None:
    """Make *pod_spec* run its unit once per index in *indices*, in turn (#393).

    Each container that reads the completion index must be ``<shell> -c
    <script>``, as every generated one is. Its script moves into the
    ``CNG_UNIT_SCRIPT`` variable, and the container instead loops over the
    indices, running the script in a fresh shell with ``JOB_COMPLETION_INDEX``
    set: the script's own ``set -e`` and exits stay inside one chunk. A failed
    chunk does not stop the rest of the bundle; the job exits non-zero at the
    end, and the completion markers tell `gapfill` which chunks to re-run.
    """
    pattern = re.compile(r'\$\{?JOB_COMPLETION_INDEX\}?')
    for container in pod_spec.get("containers", []):
        argv = list(container.get("command") or []) + list(container.get("args") or [])
        if not any(pattern.search(str(a)) for a in argv):
            continue
        if len(argv) != 3 or argv[0] not in _BUNDLE_SHELLS or argv[1] != "-c":
            raise ValueError(
                f"container {container.get('name')!r} reads its completion index but is "
                f"not `<shell> -c <script>`, so it cannot run several chunks per job; "
                f"use --chunks-per-job 1")
        shell, script = argv[0], argv[2]
        container.setdefault("env", []).append({"name": "CNG_UNIT_SCRIPT", "value": script})
        container["command"] = [shell, "-c", (
            f"# Chunks {' '.join(map(str, indices))} in turn, each in its own shell (#393).\n"
            f"# A failed chunk does not stop the rest; the job fails at the end.\n"
            f"failed=\"\"\n"
            f"for i in {' '.join(map(str, indices))}; do\n"
            f"  echo \"=== chunk $i ===\"\n"
            f"  JOB_COMPLETION_INDEX=$i {shell} -c \"$CNG_UNIT_SCRIPT\" || failed=\"$failed $i\"\n"
            f"done\n"
            f"if [ -n \"$failed\" ]; then\n"
            f"  echo \"Chunks that failed in this job:$failed\" >&2\n"
            f"  exit 1\n"
            f"fi\n")]
        container.pop("args", None)


def _replace_completion_index(pod_spec: Dict[str, Any], index: int):
    """
    Replace all occurrences of ${JOB_COMPLETION_INDEX} in container
    command and args strings with the literal index value.
    """
    pattern = re.compile(r'\$\{?JOB_COMPLETION_INDEX\}?')
    replacement = str(index)

    for container in pod_spec.get("containers", []):
        if "command" in container:
            container["command"] = [
                pattern.sub(replacement, s) for s in container["command"]
            ]
        if "args" in container:
            container["args"] = [
                pattern.sub(replacement, s) for s in container["args"]
            ]


def save_armada_yaml(armada_spec: Dict[str, Any], output_path: str):
    """Save Armada submission spec to YAML file."""
    def str_representer(dumper, data):
        if '\n' in data:
            return dumper.represent_scalar('tag:yaml.org,2002:str', data, style='|')
        return dumper.represent_scalar('tag:yaml.org,2002:str', data)

    yaml.add_representer(str, str_representer)

    with open(output_path, 'w') as f:
        yaml.dump(armada_spec, f, default_flow_style=False, sort_keys=False)
    print(f"Armada YAML saved to {output_path}")


def _cpu_cores(quantity) -> float:
    """Cores in a Kubernetes CPU quantity ("16", "3500m")."""
    text = str(quantity).strip()
    return float(text[:-1]) / 1000.0 if text.endswith("m") else float(text)


def _memory_bytes(quantity) -> float:
    """Bytes in a Kubernetes memory quantity ("32Gi", "34G", "512Mi")."""
    text = str(quantity).strip()
    units = {"Ki": 2 ** 10, "Mi": 2 ** 20, "Gi": 2 ** 30, "Ti": 2 ** 40,
             "k": 10 ** 3, "K": 10 ** 3, "M": 10 ** 6, "G": 10 ** 9, "T": 10 ** 12}
    for suffix in sorted(units, key=len, reverse=True):
        if text.endswith(suffix):
            return float(text[:-len(suffix)]) * units[suffix]
    return float(text)


def _oversized_containers(job_spec: Dict[str, Any], max_cpu: Optional[str],
                          max_memory: Optional[str]) -> List[str]:
    """Descriptions of this job's containers that ask for more than an Armada
    pod may have; empty when every one fits (issue #183)."""
    over = []
    for c in _extract_pod_spec(job_spec).get("containers", []):
        res = c.get("resources", {})
        asked = {**res.get("requests", {}), **res.get("limits", {})}
        if max_cpu and "cpu" in asked and _cpu_cores(asked["cpu"]) > _cpu_cores(max_cpu):
            over.append(f"cpu {asked['cpu']} > {max_cpu}")
        if (max_memory and "memory" in asked
                and _memory_bytes(asked["memory"]) > _memory_bytes(max_memory)):
            over.append(f"memory {asked['memory']} > {max_memory}")
    return over


_BATCH_SUFFIX = re.compile(r"-\d{4}$")


def _remove_step_files(stem: Path) -> None:
    """Delete ``<stem>.yaml`` and its ``<stem>-NNNN.yaml`` batches."""
    for f in stem.parent.glob(f"{stem.name}*.yaml"):
        rest = f.stem[len(stem.name):]
        if rest == "" or _BATCH_SUFFIX.fullmatch(rest):
            f.unlink()


def write_indexed_batches(
    job_spec: Dict[str, Any],
    stem: Path,
    queue: str,
    job_set_id: str,
    indices: List[int],
    priority_class: Optional[str] = None,
    requeues_preempted: bool = False,
    batch_size: int = ARMADA_BATCH_SIZE,
    chunks_per_job: Optional[int] = None,
) -> List[str]:
    """Write an indexed Job's Armada jobs for *indices*, in batch files.

    Up to *batch_size* Armada jobs go in ``<stem>.yaml``; more are split into
    ``<stem>-0000.yaml``, ``<stem>-0001.yaml``, ... of *batch_size* each, all in
    one job set (#373). Each job runs *chunks_per_job* indices (#393; None
    reads the Job's annotation), so a file holds batch_size × chunks_per_job
    indices. Files from an earlier run of the same step are removed first, so
    a smaller rerun leaves no stale batch behind.
    """
    if batch_size < 1:
        raise ValueError(f"batch_size must be at least 1, got {batch_size}")
    if chunks_per_job is None:
        chunks_per_job = job_chunks_per_job(job_spec)
    _remove_step_files(stem)
    # Whole bundles per file, so no Armada job straddles two files.
    batch_size *= check_chunks_per_job(chunks_per_job)
    if len(indices) <= batch_size:
        batches = [(stem.with_name(f"{stem.name}.yaml"), indices)]
    else:
        batches = [
            (stem.with_name(f"{stem.name}-{k:04d}.yaml"), indices[start:start + batch_size])
            for k, start in enumerate(range(0, len(indices), batch_size))
        ]
    written = []
    for n, (path, batch) in enumerate(batches):
        spec = k8s_indexed_job_to_armada(
            job_spec, queue=queue, job_set_id=job_set_id,
            priority_class=priority_class, indices=batch,
            requeues_preempted=requeues_preempted, warn=(n == 0),
            chunks_per_job=chunks_per_job)
        save_armada_yaml(spec, str(path))
        written.append(str(path))
    return written


def convert_workflow_to_armada(
    k8s_yaml_dir: str,
    dataset_name: str,
    queue: str = "geo-workflows",
    output_dir: Optional[str] = None,
    priority_class: Optional[str] = None,
    max_cpu: Optional[str] = None,
    max_memory: Optional[str] = None,
    requeues_preempted: bool = False,
    batch_size: int = ARMADA_BATCH_SIZE,
    defer_steps: Optional[set] = None,
) -> List[str]:
    """
    Convert a directory of k8s Job YAMLs to Armada submission YAMLs.

    Reads each job YAML from k8s_yaml_dir, converts to Armada format,
    and writes to output_dir (defaults to k8s_yaml_dir).

    Args:
        k8s_yaml_dir: Directory containing k8s Job YAML files
        dataset_name: Dataset name (used for job set IDs)
        queue: Armada queue name. On NRP, queues map one-to-one onto cluster
            namespaces, so callers normally pass the workflow's namespace.
        output_dir: Output directory (defaults to k8s_yaml_dir)
        priority_class: Armada priority class applied to every converted job,
            as a literal name or a shorthand ("default", "preemptible",
            "high"). Defaults to DEFAULT_ARMADA_PRIORITY_CLASS when None
            (issue #183).
        max_cpu, max_memory: The largest pod the cluster admits for Armada,
            e.g. "16" and "32Gi" on NRP, where Armada pods have no controller
            and an admission webhook refuses bigger ones. A job asking for more
            raises before any file is written: submitted, every one of its
            jobs would fail at admission, and `armadactl submit --dry-run`
            does not catch it (#183). None skips the check.
        requeues_preempted: Whether the Armada server requeues a preempted
            job (the profile's armada_requeues_preempted). NRP's does not.
        batch_size: Most Armada jobs per file. An indexed Job with more
            completions is written as numbered batch files (#373).
        defer_steps: Steps to leave unwritten, e.g. {"hex"} for a planned
            vector build, whose chunk count is known only after its plan step
            runs; ``armada_hex_from_plan`` writes those later. They are still
            checked against max_cpu and max_memory here.

    Returns:
        List of generated Armada YAML file paths

    Raises:
        ValueError: If a job asks for more than max_cpu or max_memory.
    """
    k8s_path = Path(k8s_yaml_dir)
    out_path = Path(output_dir) if output_dir else k8s_path
    out_path.mkdir(parents=True, exist_ok=True)

    generated = []

    # Process each job YAML (skip workflow/configmap/rbac files)
    skip_files = {"workflow.yaml", "configmap.yaml", "workflow-rbac.yaml"}

    jobs = []
    for yaml_file in sorted(k8s_path.glob(f"{dataset_name}-*.yaml")):
        if yaml_file.name in skip_files:
            continue
        with open(yaml_file) as f:
            job_spec = yaml.safe_load(f)
        if job_spec and job_spec.get("kind") == "Job":
            jobs.append((yaml_file, job_spec))

    # All jobs are checked before any is written, so a refused workflow leaves
    # no partial set of Armada files behind.
    oversized = {
        yaml_file.name: over for yaml_file, job_spec in jobs
        if (over := _oversized_containers(job_spec, max_cpu, max_memory))
    }
    if oversized:
        detail = "\n".join(f"  {name}: {', '.join(over)}" for name, over in oversized.items())
        raise ValueError(
            f"These jobs ask for more than an Armada pod may have "
            f"({max_cpu} cpu, {max_memory} memory):\n{detail}\n"
            f"Armada pods have no controller, and this cluster's admission webhook "
            f"refuses such a pod past that size, so each job would fail at admission "
            f"after submission. Make the units smaller instead: a finer "
            f"--chunk-resolution (or --max-hex-memory) cuts each hex pod's memory "
            f"about sevenfold per level, after which --hex-memory can come down. Or "
            f"use --backend k8s, whose Job-managed pods are not capped.")

    for yaml_file, job_spec in jobs:
        # Derive step name from job file (e.g., "dataset-hex.yaml" -> "hex")
        step = yaml_file.stem.replace(f"{dataset_name}-", "")
        job_set_id = f"{dataset_name}-{step}"

        # Check if this is an indexed job
        is_indexed = job_spec.get("spec", {}).get("completionMode") == "Indexed"

        stem = out_path / f"armada-{yaml_file.stem}"
        if defer_steps and step in defer_steps:
            _remove_step_files(stem)
            continue
        if is_indexed:
            generated += write_indexed_batches(
                job_spec, stem, queue=queue, job_set_id=job_set_id,
                indices=list(range(job_spec["spec"]["completions"])),
                priority_class=priority_class,
                requeues_preempted=requeues_preempted, batch_size=batch_size)
            continue
        else:
            armada_spec = k8s_job_to_armada(
                job_spec,
                queue=queue,
                job_set_id=job_set_id,
                priority_class=priority_class,
                requeues_preempted=requeues_preempted,
            )

        out_file = out_path / f"armada-{yaml_file.name}"
        save_armada_yaml(armada_spec, str(out_file))
        generated.append(str(out_file))

    return generated


def _plan_chunk_count(plan_url: str, endpoint: str, https: bool = True) -> int:
    """Rows in a chunk plan, read from where the workflow was generated.

    Uses the store's public endpoint, signed with ``AWS_ACCESS_KEY_ID`` /
    ``AWS_SECRET_ACCESS_KEY`` when they are set (a private bucket), and
    anonymously otherwise.
    """
    import duckdb
    if not (endpoint or "").strip():
        # DuckDB reads an empty ENDPOINT as AWS's, and would offer the key
        # there (#384). Fail closed instead.
        raise ValueError("No S3 endpoint to read the chunk plan from")
    con = duckdb.connect()
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    key = os.environ.get("AWS_ACCESS_KEY_ID", "")
    secret = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
    def q(value: str) -> str:
        return "'" + value.replace("'", "''") + "'"
    con.execute(
        f"CREATE OR REPLACE SECRET plan_s3 (TYPE S3, KEY_ID {q(key)}, SECRET {q(secret)}, "
        f"ENDPOINT {q(endpoint)}, USE_SSL {q('true' if https else 'false')}, "
        f"URL_STYLE 'path', REGION 'us-east-1')")
    return con.execute(f"SELECT count(*) FROM read_parquet({q(plan_url)})").fetchone()[0]


def armada_hex_from_plan(
    spec_path: str,
    chunks: Optional[int] = None,
    batch_size: Optional[int] = None,
    chunks_per_job: Optional[int] = None,
) -> List[str]:
    """Write a planned vector build's Armada hex jobs once its plan exists.

    The hex chunk count of a planned build is decided by its plan step, after
    convert. On k8s the orchestrator sizes the hex Job to the plan; Armada files
    are written ahead of time, so `workflow --backend armada` defers the hex
    step and writes *spec_path* (``armada-<name>-hex.json``) instead (#373).
    Run this after the plan step: it reads the plan's chunk count, or takes
    *chunks* (the "Chunks:" line of the plan job's log), and writes exactly that
    many hex chunks in batch files. Each Armada job runs *chunks_per_job*
    of them in turn; None takes what the workflow recorded (#393).

    Returns:
        The Armada files written, in submit order.
    """
    spec_file = Path(spec_path)
    spec = json.loads(spec_file.read_text())
    out_dir = spec_file.parent
    with open(out_dir / spec["k8s_yaml"]) as f:
        job_spec = yaml.safe_load(f)
    bound = job_spec["spec"]["completions"]
    if chunks is None:
        chunks = _plan_chunk_count(spec["plan_url"], spec["s3_public_endpoint"])
        print(f"Plan {spec['plan_url']}: {chunks:,} chunks")
    if chunks < 1:
        raise ValueError(f"the plan has {chunks} chunks; nothing to submit")
    if chunks > bound:
        raise ValueError(
            f"{chunks:,} chunks is past the hex Job's {bound:,} completions, the "
            f"bound its plan step was given; the plan and this workflow disagree. "
            f"Regenerate the workflow and rerun its plan step.")
    return write_indexed_batches(
        job_spec, out_dir / f"armada-{Path(spec['k8s_yaml']).stem}",
        queue=spec["queue"], job_set_id=spec["job_set_id"],
        indices=list(range(chunks)), priority_class=spec.get("priority_class"),
        requeues_preempted=spec.get("requeues_preempted", False),
        batch_size=batch_size or spec.get("batch_size", ARMADA_BATCH_SIZE),
        chunks_per_job=chunks_per_job)
