# Agent Instructions: Dataset Processing

You are working in a repository that uses `hexbuild` to process geospatial data into cloud-native formats on a Kubernetes cluster. This document tells you everything you need to know.

Alongside it, `.claude/skills/` carries three skills that load automatically for
agents working in this repo: `nrp-k8s-batch` (cluster batch jobs), `nrp-s3`
(Ceph S3 endpoints, credentials, buckets) and `gdal-remote` (reading remote
rasters/vectors without downloading). They live here rather than in a global
skills directory so they are version-matched to this code and reviewed in the
same PR as the changes they describe.

## What You Are Doing

You are taking source geospatial data and producing three outputs per dataset:

| Format | File | Use |
|--------|------|-----|
| GeoParquet | `dataset.parquet` | Analytical queries with DuckDB/Polars |
| PMTiles | `dataset.pmtiles` | Web map visualization |
| H3 Hex Parquet | `dataset/hex/h0={cell}/data_0.parquet` | Spatial joins and aggregation |

You do **not** process data locally. You generate Kubernetes jobs that do the processing on the cluster.

The `hexbuild` CLI and all its dependencies (GDAL, PROJ, exactextract, ...) are provided by the project's Docker image — there is no local virtualenv. Run the CLI from the image, e.g. `docker run --rm -v "$PWD":/app -w /app ghcr.io/schmidtdse/hexbuild:latest hexbuild ...`. The `hexbuild ...` commands below are what you run inside that container.

## How To Process a Dataset

### Step 1: Identify the source data

Find the public URL to the source data. If it's already uploaded to S3, it will be at:
```
https://s3-west.nrp-nautilus.io/<bucket>/raw/<filename>
```

For multi-layer files (GDB, GPKG), inspect the layers:
```bash
ogrinfo /vsicurl/<source-url>
```

### Step 2: Generate the pipeline

Run `hexbuild workflow` locally — this only generates YAML files, it does not process data:

```bash
hexbuild workflow \
  --dataset <name> \
  --source-url <url> \
  --bucket <bucket> \
  --h3-resolution 10 \
  --parent-resolutions "9,8,0" \
  --hex-memory 32Gi \
  --max-completions 200 \
  --max-parallelism 50 \
  --output-dir catalog/<dataset>/k8s/<name>
```

Add `--layer <LayerName>` for multi-layer sources.

**For multi-layer sources**, run one workflow command per spatial layer:
```bash
hexbuild workflow --dataset mydata/fee --layer FeeLayer ...
hexbuild workflow --dataset mydata/easement --layer EasementLayer ...
```

The `/` in `--dataset` creates hierarchical S3 paths while using `-` in k8s job names.

### Step 3: Apply to the cluster

```bash
kubectl apply -f catalog/<dataset>/k8s/<name>/<name>-setup-bucket.yaml \
              -f catalog/<dataset>/k8s/<name>/<name>-convert.yaml \
              -f catalog/<dataset>/k8s/<name>/workflow.yaml
```

The workflow orchestrator handles the rest: setup-bucket → convert → plan → pmtiles + hex (parallel) → repartition → checksums. The checksums step reads every output back and writes `dataset.checksums.json`, the `file:size` and `file:checksum` the STAC assets need. The plan step cuts the GeoParquet into hex chunks by estimated H3 cells, and the orchestrator sizes the hex Job to it. The hex YAML as generated holds only an upper bound, so apply it through `workflow.yaml` rather than by hand.

### Step 4: Monitor

```bash
kubectl get jobs | grep <name>       # Job status
kubectl logs job/<name>-convert      # Check conversion
kubectl logs job/<name>-plan         # Hex chunk plan: chunk count, largest chunk, any raised budget
kubectl logs job/<name>-workflow     # Orchestrator log
```

A complete run for a ~300K feature dataset typically takes 1-2 hours.

### Step 5: Document

After processing completes, create:
- `catalog/<dataset>/stac/README.md` — data dictionary, usage examples, citation
- `catalog/<dataset>/stac/stac-collection.json` — STAC metadata

Upload to the bucket:
```bash
rclone copy catalog/<dataset>/stac/README.md nrp:<bucket>/
rclone copy catalog/<dataset>/stac/stac-collection.json nrp:<bucket>/
```

## Common Parameters

| Parameter | Default | When to change |
|-----------|---------|----------------|
| `--h3-resolution` | 10 | Lower (8, 6) for coarser data or very large features |
| `--hex-memory` | 8Gi | Increase to 32Gi or 64Gi for large/complex geometries |
| `--hex-cpu` | 4 | Lower to 1 when chunks are small: DuckDB uses one thread per core, and smaller pods pack more per node |
| `--plan-memory`, `--pmtiles-memory` | 8Gi | Independent of `--hex-memory`. Raise `--pmtiles-memory` for many features or attributes, or split with `--pmtiles-chunks` |
| `--max-completions` | 200 | Keep at 200 for datasets > 50K features |
| `--max-parallelism` | 50 | Reduce if cluster is already busy |
| `--parent-resolutions` | "9,8,0" | Almost never change this |
| `--cells-per-chunk` | 5,000,000 | Hex chunks are planned by estimated H3 cells. Lower it if hex pods OOM or straggle; raise it if there are too many tiny pods |
| `--chunk-size` | (planned) | A fixed number of features per chunk instead of a plan. Mutually exclusive with `--cells-per-chunk` |
| `--intermediate-chunk-size` | auto | Decrease if hex pods OOM during unnest step |
| `--repartition-pod-rows` | 100,000,000 | A hex with more rows is repartitioned by several pods, each writing whole h0 partitions. Lower it if repartition pods are preempted or slow |

`raster-workflow` additionally takes:

| Parameter | Default | When to change |
|-----------|---------|----------------|
| `--hex-cpu` | 4 | Raise for faster hex pods; also raises the default `--hex-workers` |
| `--hex-workers` | one per `--hex-cpu` | **Lower it first when a raster hex pod OOMs** — see Troubleshooting |
| `--hex-chunk-size` | 100000 | Lower when fewer workers alone is too coarse a step |
| `--h0-subset` | all 122 cells | List the h0 grid **positions** a regional source overlaps |
| `--h0-cells` | all 122 cells | The same list, as H3 **base cell numbers** — use this one if you computed the list with the H3 library, because the two numberings both run 0-121 and the wrong one is always in range (#213) |

## Resource norms

Size generated pods to **50Gi ephemeral storage and 200 concurrent pods**, even
though the default namespace does not enforce them.

`geo-workflows` — the default since v0.6.0, and the standard now — carries no
cpu, memory or pod quota at all, only priority-class bans. `biodiversity` caps
pods at 200. Sizing for the stricter of the two keeps a build portable between
namespaces and keeps it a good neighbour on a shared cluster, so treat the
limits as house style rather than as something the cluster will tell you about.

The pod limit binds on **parallelism, not completions** — a `pods: 200` quota
counts pods alive at one moment, and an indexed Job creates at most
`parallelism` of them at a time. An 842-completion fan-out at
`--max-parallelism 61` is fine. Completions carry a separate ~200 guideline for
a different reason (etcd pressure on one indexed Job); past it, use
`--backend auto` to route to Armada, where microslicing into thousands of small
units is the intended shape. On NRP each Armada job runs 8 of those units in turn
(`--chunks-per-job`, #393): NRP limits Armada to 1 pod/s per queue and asks for
jobs of 10+ minutes, after a burst of ~29k short jobs overloaded its control
plane. Do not lower it to 1 for a large fan-out.

`tests/test_k8s_workflows.py::TestResourceNorms` asserts this against the
emitted manifests, so a new default cannot quietly exceed it.

⚠️ Priority classes: `geo-workflows` bans `default`, `owner`, `nice`,
`batch-low` and the system classes outright (`pods: 0`). Generated pods omit
`priorityClassName` entirely, which is *not* the same as setting it to
`default` — the latter is banned. Do not "fix" a manifest by adding it.

## S3 Bucket Layout

```
bucket/
├── raw/                         # Source data
├── dataset.parquet              # GeoParquet
├── dataset.pmtiles              # PMTiles
├── dataset/
│   └── hex/
│       └── h0={cell}/data_0.parquet
├── dataset.checksums.json       # file:size + file:checksum of each output, for the STAC assets
├── dataset.usage.json           # vector and raster/mdim sub-h0 builds: what the hex pods used, and the build's shape
├── README.md
└── stac-collection.json
```

## Troubleshooting

**Convert fails → check logs:**
```bash
kubectl logs job/<name>-convert
```

**Hex pods OOM → increase memory or chunks:**
Regenerate with `--hex-memory 64Gi` or `--max-completions 200`, delete failed job, reapply.

**Raster hex pods OOM → fewer chunks in flight, not more memory:**
A raster hex pod's peak RSS is roughly `--hex-workers × --hex-chunk-size × bytes
per cell`, and `--hex-workers` is the lever to reach for first. Raising
`--hex-memory` past ~128Gi makes the pod contend for scarce large-RAM nodes,
which converts a retryable OOM into an unschedulable pod — strictly worse.

```bash
hexbuild raster-workflow ... --hex-cpu 8 --hex-workers 8
```

Both knobs are written into the manifest as `CNG_HEX_WORKERS` /
`CNG_HEX_CHUNK_SIZE` whether or not you pass them, so a tuned pod survives
regeneration and its memory profile is readable from the YAML alone. The
generator prints the resulting profile when it runs.

**Hex pods preempted or crawling:** generated pods use default priority (no
`priorityClassName`). Do not add `opportunistic` to a long fan-out — on NRP it is
priority -2000000000 and preemption exposure scales with runtime; a measured
LANDFIRE build spread 5x in runtime because of it. It is still the right choice
for genuinely interruptible work, or when a build must exceed its namespace
quota, via `--priority-class opportunistic`. The exception is a raster or mdim
hex fan-out chunked below h0 (`--chunk-resolution`): on NRP its short pods get
`opportunistic` by default (#395). Pass `--priority-class ''` to keep default
priority there.

**S3 throttling (503 SlowDown):** Transient. Wait a few minutes and retry.

**Workflow stuck → check what step it's on:**
```bash
kubectl logs job/<name>-workflow
kubectl get jobs | grep <name>
```

## What NOT To Do

- **Do not process data locally.** The CLI generates k8s jobs. You apply them. The cluster does the work.
- **Do not modify `hexbuild/` source code** unless fixing a bug in the tool itself. User workflows only touch `catalog/` and generated YAML.
- **Do not hardcode S3 endpoints or credentials.** The generated jobs handle S3 configuration (internal endpoints, secrets) automatically.
- **Do not exceed 200 completions per job.** This is a hard limit to avoid overwhelming the cluster's etcd.
- **Do not build environments or run tests, MREs or the CLI on the dev pod.** That includes `uv venv`, `pip install -e .`, `pytest` and `hexbuild workflow`. The dev pod is shared and small, and installing the package there has crashed it. Reading code, `git`, `gh` and `kubectl` are fine locally; everything that executes the tool goes in a cluster Job (next section).

## Verifying Changes to the Tool

When fixing a bug in `hexbuild/`:

1. **Reproduce first.** Run the issue's MRE against the released image (`ghcr.io/schmidtdse/hexbuild:<version>`, or `ghcr.io/boettiger-lab/datasets:<version>` up to 0.22.12) *before* writing code. Issues filed against old versions are often already fixed.
2. **Test the branch on the cluster.** Push the branch, then run a short Job on the image that clones it, installs it over the image's copy, and runs the MRE and the relevant tests:

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: verify-<issue>
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 10800
  template:
    spec:
      priorityClassName: opportunistic   # short, interruptible check
      restartPolicy: Never
      containers:
        - name: worker
          image: ghcr.io/schmidtdse/hexbuild:latest
          command: ["bash", "-c"]
          args:
            - |
              git clone -q --depth 1 -b <branch> https://github.com/SchmidtDSE/hexbuild.git /src && cd /src
              pip install -q -e ".[dev]" -e ./compat
              python -m pytest tests/test_<area>.py -q -p no:cacheprovider
          resources:
            requests: {cpu: "2", memory: "4Gi"}
            limits: {cpu: "2", memory: "4Gi"}
```

```bash
kubectl -n geo-workflows apply -f verify.yaml
kubectl -n geo-workflows wait --for=condition=complete job/verify-<issue> --timeout=900s
kubectl -n geo-workflows logs job/verify-<issue>
kubectl -n geo-workflows delete job verify-<issue>
```

CI (`test` + `lint`) runs the full suite in the same image on every PR, so it is the final gate. The Job is for getting the answer before you open the PR.

## Maintaining This Repo

These rules are for changes to the tool itself: fixes, features, reviews and releases.

### Scope

- **This repo holds generic tooling only:** the engine and the workflow generators. Dataset builds, configs and one-off pipelines belong in [SchmidtDSE/geo-workflows](https://github.com/SchmidtDSE/geo-workflows).
- When an issue comes from one dataset, fix the general library path. In code comments, issues and PRs, name the dataset only as the place where the bug surfaced.
- **DuckDB is the standard for reading, writing and rewriting geometry.** Downstream apps read its GeoParquet, so do not route the convert or ingest path through GDAL. If DuckDB cannot handle an input, raise a clear error or warning, and add at most a narrow fallback that first converts that input to something DuckDB reads.
- Do not take an issue's root cause on trust. Reproduce it on a small file before designing a fix.

### Working on a change

- **Start from current `main`.** Run `git fetch` and compare first, since a local checkout can be dozens of commits behind. If there is uncommitted work, check it against upstream and report it. Never discard it without asking.
- **Decisions, findings and the roadmap go in GitHub issues or PR bodies.** The roadmap is #114. Agent memory and local disk are not shared or versioned, so they must never hold the only copy.
- **Verify with the test suite and tiny fixtures,** never with a real dataset build. If a check needs more than a handful of pods or about 15 minutes, shrink it to a fixture or ask first. Benchmarks on real data belong in geo-workflows.
- Changes under `hexbuild/` or `compat/` need a line under `[Unreleased]` in `CHANGELOG.md`, or the `no-changelog` label. CI checks this.
- Lint with the command CI uses: `ruff check hexbuild/ compat/ --select E,F,W --ignore E501`.

### Merging

- Squash-merge, and delete the branch.
- **Never merge or release while `test` or `lint` is failing.** Read the failure first, even if it looks unrelated.
- Do not chain a merge or a release onto a command that waits for CI. Wait, read the result, then merge as a separate step.
- To close several issues from one PR, repeat the keyword: `Closes #1, closes #2`.
- PRs do not build the Docker image; `docker.yml` runs on pushes to `main` and on tags. After merging a `Dockerfile` or dependency change, check that the build succeeded and run the new `latest` in a short Job before releasing.

### Releasing

Publishing a GitHub Release uploads to PyPI through trusted publishing (`release.yml`, environment `pypi`), so no token is needed. PyPI never accepts the same version twice.

1. Set the new version in `pyproject.toml`, `hexbuild/__init__.py` and `docs/conf.py`.
2. In `CHANGELOG.md`, move `[Unreleased]` into a dated section and add the version's link near the bottom.
3. Open a PR titled `Release vX.Y.Z`, and merge it once CI is green.
4. Create the release from the merged commit:
   ```bash
   gh release create vX.Y.Z --target <main sha> --title vX.Y.Z --notes-file <notes>
   ```
5. Check that the PyPI upload and the versioned image build both succeeded.

`compat/` is the old `cng-datasets` name, a second package with its own version. Raise the version in `compat/pyproject.toml` only when that directory changes; otherwise the upload is skipped. When authors or funding change, update `CITATION.cff` and `.zenodo.json`.

### Cluster behaviour to know

- **DuckDB sees the host's cores, not the pod's.** NRP sets no CPU quota, so DuckDB in a 4-CPU pod can start 48 threads, and a memory-bound step then passes or fails by chance. Generated hex manifests set `CNG_POD_CPU` and the code sets DuckDB's threads from it. When a DuckDB step runs out of memory or is flaky, check `current_setting('threads')` first, and run a memory-bound reproduction more than once.
- **S3 stalls on s3-west are not caused by our jobs.** They can take an hour or more to clear. Do not cut parallelism or shorten DuckDB's HTTP retries because of them: the long retries are what let a pod ride one out. Act only if a pod actually fails.

## Reference: Complete PAD-US Example

PAD-US is a multi-layer GDB with 5 spatial layers. Each was processed with a separate workflow:

```bash
# Upload raw data first (one-time)
rclone copy PADUS4_1Geodatabase.gdb nrp:public-padus/raw/PADUS4_1Geodatabase.gdb -P

# Generate and apply each layer
for args in \
  "padus-4-1/fee PADUS4_1Fee" \
  "padus-4-1/easement PADUS4_1Easement" \
  "padus-4-1/proclamation PADUS4_1Proclamation" \
  "padus-4-1/marine PADUS4_1Marine" \
  "padus-4-1/combined PADUS4_1Combined_Proclamation_Marine_Fee_Designation_Easement"; do
  set -- $args
  hexbuild workflow \
    --dataset "$1" \
    --source-url https://s3-west.nrp-nautilus.io/public-padus/raw/PADUS4_1Geodatabase.gdb \
    --bucket public-padus \
    --layer "$2" \
    --h3-resolution 10 --hex-memory 32Gi --max-completions 200 --max-parallelism 50 \
    --parent-resolutions "9,8,0" \
    --output-dir "catalog/pad-us/k8s/$(echo $1 | cut -d/ -f2)"
done

# Apply all workflows
for layer in fee easement proclamation marine combined; do
  kubectl apply \
    -f catalog/pad-us/k8s/$layer/*-setup-bucket.yaml \
    -f catalog/pad-us/k8s/$layer/*-convert.yaml \
    -f catalog/pad-us/k8s/$layer/workflow.yaml
done
```

Non-spatial lookup tables in the GDB were converted locally:
```bash
for table in Public_Access Category DesignationType ManagerType; do
  ogr2ogr -f Parquet "$table.parquet" /vsicurl/<source-url>.gdb "$table"
done
rclone copy *.parquet nrp:public-padus/padus-4-1/lookup/ -P
```
