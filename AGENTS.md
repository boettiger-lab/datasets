# Agent Instructions: Dataset Processing

You are working in a repository that uses `cng-datasets` to process geospatial data into cloud-native formats on a Kubernetes cluster. This document tells you everything you need to know.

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

The `cng-datasets` CLI and all its dependencies (GDAL, PROJ, exactextract, ...) are provided by the project's Docker image — there is no local virtualenv. Run the CLI from the image, e.g. `docker run --rm -v "$PWD":/app -w /app ghcr.io/schmidtdse/hexbuild:latest cng-datasets ...`. The `cng-datasets ...` commands below are what you run inside that container.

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

Run `cng-datasets workflow` locally — this only generates YAML files, it does not process data:

```bash
cng-datasets workflow \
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
cng-datasets workflow --dataset mydata/fee --layer FeeLayer ...
cng-datasets workflow --dataset mydata/easement --layer EasementLayer ...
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
cng-datasets raster-workflow ... --hex-cpu 8 --hex-workers 8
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
- **Do not modify `cng_datasets/` source code** unless fixing a bug in the tool itself. User workflows only touch `catalog/` and generated YAML.
- **Do not hardcode S3 endpoints or credentials.** The generated jobs handle S3 configuration (internal endpoints, secrets) automatically.
- **Do not exceed 200 completions per job.** This is a hard limit to avoid overwhelming the cluster's etcd.
- **Do not build environments or run tests, MREs or the CLI on the dev pod.** That includes `uv venv`, `pip install -e .`, `pytest` and `cng-datasets workflow`. The dev pod is shared and small, and installing the package there has crashed it. Reading code, `git`, `gh` and `kubectl` are fine locally; everything that executes the tool goes in a cluster Job (next section).

## Verifying Changes to the Tool

When fixing a bug in `cng_datasets/`:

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
              pip install -q -e ".[dev]"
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
  cng-datasets workflow \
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
