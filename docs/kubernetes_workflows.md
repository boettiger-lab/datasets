# Kubernetes Workflows

Generate and run complete Kubernetes workflows for large-scale geospatial processing.

## Overview

`hexbuild workflow`, `raster-workflow` and `mdim-workflow` generate every manifest a build needs and an orchestrator Job that runs them in order inside the cluster. Nothing runs on the machine that generates the YAML, and once the orchestrator is applied you can disconnect.

The steps all call the same Python functions documented in the [API reference](api_reference.md), so a small dataset can be converted directly in Python without any of this.

## Architecture

### Vector pipeline

`hexbuild workflow` writes these files to `--output-dir`:

| File | Purpose |
|------|---------|
| `<name>-setup-bucket.yaml` | Create the S3 bucket with a public-read policy and CORS |
| `<name>-convert.yaml` | Read the source, reproject to EPSG:4326 and write GeoParquet |
| `<name>-plan.yaml` | Cut the GeoParquet into hex chunks by estimated H3 cells |
| `<name>-pmtiles.yaml` | Build PMTiles vector tiles |
| `<name>-hex.yaml` | H3 tiling as an indexed Job, one completion per chunk |
| `<name>-repartition.yaml` | Consolidate the chunks into `hex/h0=<cell>/data_0.parquet` |
| `<name>-repartition-parts.yaml`, `<name>-repartition-join.yaml`, `<name>-repartition-finish.yaml` | Used only for a large hex: write the h0 partitions in several pods, put together those divided among pods, then check them and remove the chunks |
| `<name>-checksums.yaml` | Write `<dataset>.checksums.json`: the size and sha2-256 checksum of every output, for its STAC assets |
| `configmap.yaml` | The step manifests above, packaged for the orchestrator |
| `workflow-rbac.yaml` | ServiceAccount, Role and RoleBinding, shared by every workflow in a namespace |
| `workflow.yaml` | Orchestrator Job: setup-bucket → convert → plan → (pmtiles ∥ hex) → repartition → checksums |

### Sizes and checksums

Portolan asks every data asset for `file:size` and `file:checksum` (PORTO-CORE-028/029). The last step of `workflow` and `raster-workflow` reads each output back from S3 and writes `s3://<bucket>/<dataset>.checksums.json` (#340):

```json
{
  "bucket": "public-census",
  "generator": "hexbuild 0.15.0",
  "created": "2026-11-18T20:00:00Z",
  "files": {
    "census-2024/county.parquet": {"file:size": 1234, "file:checksum": "1220…", "created": "2026-11-18T19:40:12Z"},
    "census-2024/county/hex/h0=577199624117288959/data_0.parquet": {"…": "…"}
  },
  "prefixes": {
    "census-2024/county/hex/": {"file:size": 98765, "file_count": 122}
  }
}
```

Keys are object keys relative to the bucket. A `files` entry merges into a STAC asset as it is: the checksum is a sha2-256 multihash in hex, and `created` is the object's last-modified time. The hex directory is a glob, which a single checksum cannot describe, so it gets a total size and file count under `prefixes` instead (see Hex partitions in STAC). The PMTiles step now finishes before the workflow does, since its output is read here. A raster workflow lists the COGs it wrote, not a source that was already a COG.

The same command backfills a dataset built before this step existed:

```bash
hexbuild checksums s3://<bucket>/<ds>.parquet s3://<bucket>/<ds>.pmtiles s3://<bucket>/<ds>/hex/ \
  --output s3://<bucket>/<ds>.checksums.json
```

A target ending in `/` is a prefix. A named object that is missing fails the command rather than being left out.

### Large vector datasets: chunked PMTiles

The PMTiles step runs in one pod by default. It writes the whole dataset as GeoJSONSeq to local disk and tiles it with one tippecanoe, which stops working at tens of millions of features: the intermediate outgrows the pod's disk and tippecanoe runs for hours. `--pmtiles-chunks N` replaces it with four jobs (#83):

| File | Purpose |
|------|---------|
| `<name>-pmtiles-parts.yaml` | Indexed Job. Pod *i* tiles the *i*-th of N contiguous row ranges at zooms `--pmtiles-split-zoom` (default 7) and up |
| `<name>-pmtiles-overview.yaml` | One pod tiles every zoom below the split zoom from the whole dataset, simplified to half a pixel at its top zoom |
| `<name>-pmtiles-merge.yaml` | `tile-join -pk` of the overview and the parts, after both finish, into an `.mbtiles` kept beside the parts |
| `<name>-pmtiles-finish.yaml` | Writes the `.mbtiles` as the `.pmtiles` with `hexbuild pmtiles-pack`, checks and uploads it, and removes the parts |

Convert writes rows in Hilbert order, so each row range is a compact patch of the map and the parts seldom share a tile. The low zooms, where every part would land in the same few tiles, come from the overview instead. The merge refuses to run unless every part and the overview are present.

The merge passes `-pk` on purpose. Without it, `tile-join` drops any merged tile over 500 KB, features and all, and still exits 0. With it, such a tile is kept whole, and the finish step's `hexbuild pmtiles-check` reports how many tiles are over the limit and at which zooms. If it reports any, raise `--pmtiles-split-zoom` or use fewer chunks. `--pmtiles-storage` sets each pod's ephemeral storage (default 50Gi).

`tile-join` could write the `.pmtiles` itself, but it does that on one thread that mostly waits for the disk, for as long as hours, and leaves the rest of the merge pod's cpu request idle. The finish pod requests 1 cpu, and 2Gi unless the feature check is on (#457). `--pmtiles-memory` sets the memory of the other three, and of the finish pod with the feature check.

Inputs with `--no-spatial-order` still work, but their row ranges are not compact, so neighbouring parts overlap more and oversized tiles are more likely.

### PMTiles zooms, attributes and lossless high zooms

These options apply to the single-pod job and to chunked builds (#383):

| Option | Effect |
|--------|--------|
| `--pmtiles-max-zoom Z` | Highest zoom. Default: H3 resolution + 3 (z13 at resolution 10) |
| `--pmtiles-min-zoom Z` | Lowest zoom (default 0). In a chunked build, setting it to the split zoom leaves out the overview, and the merge joins the parts alone. The split zoom defaults to the min zoom when that is above 7 |
| `--pmtiles-columns a,b,c` | The attributes the tiles carry, passed to `ogr2ogr -select`. `_cng_fid` is always kept so tiles still join to the GeoParquet and the hex |
| `--pmtiles-no-drop` | Keep every feature: tippecanoe runs with `--no-feature-limit --no-tile-size-limit --no-tiny-polygon-reduction` instead of dropping any. In a chunked build it applies to the parts; the overview still drops, since a lossless low zoom of a dense layer cannot be tiled |

By default tippecanoe keeps each tile under 500 KB by dropping features: the smallest first where polygon sizes vary a lot, and the most crowded first otherwise, as in a grid, which each pod decides from the polygons it tiles. Some layers must be complete at high zooms. Statewide parcels with ~185 attributes lost parcels at z14 this way. For a layer like that, build a high-zoom-only lossless tileset, and expect `pmtiles-check` to report tiles over 500 KB:

```bash
hexbuild workflow ... --pmtiles-chunks 50 \
  --pmtiles-min-zoom 12 --pmtiles-max-zoom 16 \
  --pmtiles-columns apn,owner,land_use --pmtiles-no-drop
```

A lossless build also checks itself before it publishes (#416). After tiling, `hexbuild pmtiles-features` reads the distinct `_cng_fid` in the tiles at the lowest lossless zoom and the max zoom, then anti-joins them with the GeoParquet. In a chunked build the lowest lossless zoom is the split zoom; in a single-pod build it is the min zoom. Every missing feature is logged with its geometry type and area. The step fails if the max zoom misses a point, a line or a polygon of 5 m² or more. A smaller polygon can collapse to zero area on the tile grid, and tippecanoe drops it whatever its flags; the CA parcels had 12 such slivers, from 0.03 to 4.1 m². `--pmtiles-min-area-m2` moves that threshold. `--pmtiles-feature-check report` counts without failing, which on a build that drops features measures how much it dropped. `off` skips the check. The default is `enforce` with `--pmtiles-no-drop` and `off` otherwise. The decoder reads about 70,000 features a second per worker, so a statewide parcel layer takes a few minutes per zoom.

The plan step runs only when chunks are planned by cells (the default). With `--chunk-size` the hex Job is cut into a fixed number of features per chunk and there is no plan step. When there is a plan, the hex manifest holds only an upper bound on completions and the orchestrator resizes it to the plan, so always apply the hex step through `workflow.yaml` rather than on its own.

### Raster and mdim pipelines

`raster-workflow` writes setup-bucket, preprocess (when needed), cog, hex and repartition steps, plus a merge step when `--chunk-resolution` splits each h0 cell. `mdim-workflow` has the same shape for NetCDF and Zarr cubes. Both also write `configmap.yaml`, `workflow-rbac.yaml` and `workflow.yaml`.

## Quick Start

### 1. Generate workflow files

```bash
hexbuild workflow \
  --dataset my-dataset \
  --source-url https://example.com/data.gpkg \
  --bucket public-my-dataset \
  --h3-resolution 10 \
  --parent-resolutions "9,8,0" \
  --output-dir my-dataset/
```

Jobs run in the `geo-workflows` namespace unless `--namespace` or a profile says otherwise. Every manifest carries `metadata.namespace`, so `kubectl apply` targets that namespace whatever your current context is.

### 2. Run the workflow

```bash
# Once per namespace, and again after upgrading hexbuild
kubectl apply -f my-dataset/workflow-rbac.yaml

# Apply the step manifests and start the orchestrator (safe to re-run)
kubectl apply -f my-dataset/configmap.yaml -f my-dataset/workflow.yaml

# Monitor progress
kubectl -n geo-workflows logs -f job/my-dataset-workflow
```

## Configuration

### H3 Resolutions

```bash
--h3-resolution 10              # Primary resolution (default: 10)
--parent-resolutions "9,8,0"    # Parent hexes for aggregation
```

**Resolution Reference:**
- h12: ~3m (building-level)
- h11: ~10m (lot-level)
- h10: ~15m (street-level) - **default**
- h9: ~50m (block-level)
- h8: ~175m (neighborhood)
- h7: ~600m (district)
- h0: continent-scale (partitioning key)

### Namespace

```bash
--namespace geo-workflows  # Kubernetes namespace (default: geo-workflows, or the profile's)
```

All jobs and RBAC use the specified namespace. It is also the Armada queue unless `--armada-queue` overrides it. Every generated manifest carries
`metadata.namespace`, including the per-step Job manifests, so applying one on its own
(`kubectl apply -f <dataset>-hex.yaml`) targets the workflow's namespace rather than
whatever `kubectl` currently defaults to.

### Cluster and Storage Configuration

All cluster-specific values default to NRP Nautilus. Override any of them to target a different cluster or S3 backend — existing commands produce identical YAML without any changes.

| Flag | Default | Description |
|------|---------|-------------|
| `--s3-endpoint` | `rook-ceph-rgw-nautiluss3.rook` | Internal S3 endpoint used by job pods |
| `--s3-public-endpoint` | `s3-west.nrp-nautilus.io` | Public endpoint (used in PMTiles URL construction) |
| `--s3-secret-name` | `aws` | Kubernetes secret holding `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` |
| `--rclone-secret-name` | `rclone-config` | Kubernetes secret holding the rclone config file |
| `--rclone-remote` | `nrp` | Rclone remote name used in setup-bucket and PMTiles upload |
| `--priority-class` | omitted | Kubernetes `priorityClassName`. Omitted by default, which means default priority. Pass `opportunistic` only for short, interruptible work: on NRP it is the lowest priority and a long fan-out at that priority is preempted repeatedly |
| `--namespace` | `geo-workflows` | Namespace the jobs run in |
| `--node-affinity` | `gpu-avoid` | `gpu-avoid`: default-priority pods prefer non-GPU nodes; opportunistic pods may use any node (#421). `none` omits affinity |

#### Example: Using a profile file

Save cluster settings once, reuse across datasets:

```yaml
# ~/.config/hexbuild/profiles/my-cluster.yaml
s3_endpoint: minio.my-cluster.svc.cluster.local
s3_public_endpoint: minio.my-cluster.io
s3_secret_name: minio-credentials
rclone_secret_name: minio-rclone-config
rclone_remote: minio
priority_class: ""
node_affinity: none
```

```bash
hexbuild workflow \
  --dataset my-dataset \
  --source-url https://example.com/data.gpkg \
  --bucket my-bucket \
  --profile my-cluster \
  --output-dir my-dataset/
```

Individual flags override profile values when both are given.

#### Example: MinIO without a profile file

```bash
hexbuild workflow \
  --dataset my-dataset \
  --source-url https://example.com/data.gpkg \
  --bucket my-bucket \
  --s3-endpoint minio.my-cluster.svc.cluster.local \
  --s3-public-endpoint minio.my-cluster.io \
  --s3-secret-name minio-credentials \
  --rclone-secret-name minio-rclone-config \
  --rclone-remote minio \
  --priority-class "" \
  --node-affinity none \
  --output-dir my-dataset/
```

#### Example: Per-bucket credential scoping

Use separate S3 credentials for each dataset bucket to limit the blast radius of any single job:

```bash
# Create a scoped secret for this specific bucket
kubectl create secret generic s3-creds-my-dataset \
  --from-literal=AWS_ACCESS_KEY_ID=<bucket-specific-key> \
  --from-literal=AWS_SECRET_ACCESS_KEY=<bucket-specific-secret> \
  -n geo-workflows

# Generate workflow using the scoped secret
hexbuild workflow \
  --dataset my-dataset \
  --source-url https://example.com/data.gpkg \
  --bucket public-my-dataset \
  --s3-secret-name s3-creds-my-dataset \
  --output-dir my-dataset/
```

Jobs will use only the credentials for `public-my-dataset`, with no access to other buckets.

#### Example: Using from Python

The same options are available when calling `generate_dataset_workflow` or `generate_raster_workflow` directly:

```python
from hexbuild.k8s import generate_dataset_workflow

generate_dataset_workflow(
    dataset_name="my-dataset",
    source_urls="https://example.com/data.gpkg",
    bucket="my-bucket",
    output_dir="my-dataset/",
    # Override cluster defaults
    s3_endpoint="minio.my-cluster.svc.cluster.local",
    s3_public_endpoint="minio.my-cluster.io",
    s3_secret_name="minio-credentials",
    rclone_secret_name="minio-rclone-config",
    rclone_remote="minio",
    priority_class="",        # omit priorityClassName
    node_affinity="none",     # omit affinity
)
```

### Chunking

The hex step is an indexed Job whose completions are chunks of the GeoParquet.

- **Planned by cells (default).** The plan step estimates each feature's H3 cell count and cuts chunks at `--cells-per-chunk` (default 5,000,000), never more than 1000 features per chunk. Memory follows cells, not features, so a few continent-sized polygons get their own chunks. Lower `--cells-per-chunk` if hex pods run out of memory or straggle.
- **Fixed size.** `--chunk-size N` cuts N features per chunk with no plan step. It is mutually exclusive with `--cells-per-chunk`.
- `--max-completions` caps the number of chunks: 200 by default on k8s, the per-Job guideline, and no cap by default with `--backend armada`, where the plan alone decides. `--max-parallelism` (default 50) caps the pods alive at once.

Raster workflows chunk by H3 cell instead: one h0 base cell per pod by default, or each h0 split into its descendants at `--chunk-resolution N`. `--max-hex-memory 8Gi` picks the coarsest chunk resolution that fits the budget.

## Processing Details

### Two-pass H3 approach

1. **Hex** (`<name>-hex.yaml`): each pod tiles its chunk at the target resolution and all parent resolutions, and writes `s3://bucket/<dataset>/chunks/chunk_<id>.parquet`.
2. **Repartition** (`<name>-repartition.yaml`): reads all chunks, partitions them by h0 cell, writes `s3://bucket/<dataset>/hex/h0=<cell>/data_0.parquet` and deletes `chunks/`.

One pod does the repartition unless the hex has more than `--repartition-pod-rows` rows (default 100,000,000). Past that, the orchestrator has the pod write a plan (`<dataset>/_repartition_plan.parquet`) instead, and runs up to three more Jobs (#442):

- `<name>-repartition-parts` writes the partitions, each pod taking about that many rows. Small h0 partitions share a pod. A larger one is divided between features into sorted pieces, kept under `chunks/_repartition/`, so a single feature larger than the limit still has a pod to itself. A pod that is preempted skips what it has already published and repeats only the partition or piece it was writing. On NRP these pods run at `opportunistic`; pass `--priority-class ''` for default priority.
- `<name>-repartition-join` runs only when a partition was divided. One pod per divided partition puts its pieces together into the one file, at default priority, since a preempted join begins again.
- `<name>-repartition-finish` checks that every planned partition is published with the planned number of rows, then records the hex pods' use and deletes `chunks/`.

The files are the same either way. Each pod prints the rows and seconds per partition. Applied by hand or submitted to Armada, `<name>-repartition.yaml` always does the whole step in one pod. `--repartition-pod-rows 0` does the same for the orchestrator.

Each hex pod also writes a usage marker to `chunks/_manifest/chunk-<id>.parquet`: its measured peak memory, cpu and runtime, with the plan's estimated cells for the chunk and the cells it wrote. Before deleting `chunks/`, repartition summarises the markers into `s3://bucket/<dataset>.usage.json`, with the build's shape, a suggested `--hex-memory` and `--hex-cpu`, and memory fitted against estimated cells (#382). Read it before sizing the next build of the same shape; nothing applies it automatically.

### Output structure

```
s3://bucket/
├── <dataset>.parquet         # GeoParquet with all attributes
├── <dataset>.pmtiles         # PMTiles vector tiles
├── <dataset>.checksums.json  # size and checksum of each output (see Sizes and checksums)
├── <dataset>.usage.json      # what the hex pods used, and the build's shape
└── <dataset>/
    ├── hex/                  # H3-indexed parquet, partitioned by h0
    │   ├── h0=<cell>/data_0.parquet   # <cell> is the h0 cell id as an integer
    │   └── ...
    ├── rollup-h<R>/          # with --rollup-resolution: the hex summarised to resolution R
    │   └── h0=<cell>/data_0.parquet
    └── rollup-h<R>.stac-asset.json
```

Hex files carry one column per resolution (`h10`, `h9`, `h8`, `h0`) alongside the feature id. The GeoParquet and hex files record the hexbuild and DuckDB versions that built them in their Parquet key-value metadata.

### Coarse rollups

A hex file holds one row per native cell, so a query that joins at a coarser resolution reads every native row and groups them itself: 66.8 M h8 rows reduced to 1.38 M h6 cells for one layer, about 5 s a query. `--rollup-resolution R[,R...]` on `workflow` or `raster-workflow` adds a step after the hex (and after repartition or merge) that stores that reduction once, per h0 partition, at `s3://bucket/<dataset>/rollup-h<R>/h0=<cell>/data_0.parquet` (#391). Measured queries ran 10-14x faster with identical results.

- **Coverage** (the default, for polygon and categorical layers): one row per coarse cell and group, with `n_h<native>` the native cells the group touches, `covered_km2` the area covered and `covered_share` that area over the summed area of the cell's native children. A layer with `cover_frac` (or raster `frac`) counts each native cell by its fraction. Overlapping features of one group combine in a native cell by `--rollup-cover-combine`: `max` (default; exact when features nest, such as protected areas) or `sum`, capped at 1 (exact when they do not overlap, such as wetland types).
- **Sum** (`--rollup-value-column V`, for numeric layers): the sum of V over the native cells, NaN skipped, with `n_h<native>` the cells summed.

Rows are grouped by `--rollup-group-column COL` (one row per value) and each `--rollup-union NAME=WHERE` (one row for the records matching WHERE, e.g. `All=TRUE`), labelled in a `rollup_group` column (`--rollup-label-column` renames it). A union does not add across groups, because overlapping features are counted once, so a combined group is its own row. With neither option there is one row per cell over the whole layer. `--rollup-where SQL` filters the hex rows first.

The Job has one index per h0 cell (122), each a short pod rolling up one partition; a partition the layer does not have exits at once. Before writing, each pod checks that every group's rows hold exactly its records' native cells (or sum to their total), and that shares lie in [0, 1]. Each also writes `s3://bucket/<dataset>/rollup-h<R>.stac-asset.json`, a STAC asset to copy into the collection: href, `h3:native_resolution`, `table:columns` and a description with an example join. The rollups are in the checksums. `hexbuild rollup` runs the same step by hand, for one partition (`--h0` or `--index`). Rollups of a `--years` raster build are not yet supported.

### Hex partitions in STAC

Portolan describes a partitioned dataset with the partition extension v1.0.0 (PORTO-FMT-017): the collection declares the extension and sets `partition:scheme`, `partition:keys` and `partition:glob`. The glob must be an absolute URL a client can list, such as `s3://`, because HTTPS cannot be listed (PORTO-FMT-064). Every hex output this tool writes is a hive layout with one file per partition:

| Workflow | `partition:keys` | `partition:glob` |
|---|---|---|
| `workflow` (vector) | `h0` | `s3://<bucket>/<dataset>/hex/h0=*/data_0.parquet` |
| `raster-workflow` | `h0` | `s3://<bucket>/<dataset>/hex/h0=*/data_0.parquet` |
| `raster-workflow --years` | `year`, then `h0` | `s3://<bucket>/<dataset>/hex/year=*/h0=*/data_0.parquet` |
| `mdim-workflow` | `h0` | `s3://<bucket>/<dataset>/hex/h0=*/data_0.parquet` |

Each key is an object with a `name` and a `type`: `h0` is `int64` and `year` is `int32`. `partition:scheme` is `hive` and `partition:strategy` is `h3`. A collection with a vector hex output then carries:

```json
{
  "stac_extensions": ["https://schemas.portolan-sdi.org/incubating/partition/v1.0.0/schema.json"],
  "partition:scheme": "hive",
  "partition:strategy": "h3",
  "partition:keys": [{"name": "h0", "type": "int64", "description": "H3 resolution-0 cell id"}],
  "partition:glob": "s3://<bucket>/<dataset>/hex/h0=*/data_0.parquet"
}
```

Notes for the STAC author:

- Add these fields beside the hex asset, not instead of it. Consumers find hex by its asset key, one collection can hold several hex outputs, and the asset carries what a collection-level field cannot: `h3:*` resolutions, its own `table:columns`, `created`. rashid 0.4.0 models a partitioned collection as having no data asset for the partition files, so it still reports the hex asset's glob href (PTL-AST-012, an error) and its missing `file:checksum` (PTL-AST-003). The hex asset stays: the catalog needs it. These two findings are a known deviation, raised with Portolan (#340).
- The `h0` value in a path is the cell id as a decimal integer (`h0=577199624117288959`), the same value as the `h0` column inside the file, not the hex-string form `8029fffffffffff`. `year` is the four-digit year.
- `--h0-subset`, `--h0-cells` and a regional source write only the partitions that hold data, so the glob matches fewer than 122 files. Nothing is written for an empty partition.
- The bucket is on NRP's Ceph, not AWS, so a client reading the `s3://` URL also needs the endpoint `https://s3-west.nrp-nautilus.io`. Portolan has no field for a custom endpoint yet; that is raised upstream from data-workflows#761.
- `<dataset>.checksums.json` lists every hex file, and gives the hex prefix's total size and file count under `prefixes`; the count can go in `partition:file_count`.

`tests/test_portolan_conformance.py` runs rashid over fixture outputs in CI. Its fixture collection has no hex asset, so the data pass reaches the hex files through the glob alone; that is a choice for testing the files, not the catalog contract.

## Monitoring & Debugging

### Check status

```bash
kubectl -n geo-workflows get jobs | grep my-dataset
kubectl -n geo-workflows logs job/my-dataset-workflow   # which step the orchestrator is on
kubectl -n geo-workflows logs job/my-dataset-plan       # chunk count and largest chunk
kubectl -n geo-workflows get pods | grep my-dataset-hex
```

### Common issues

**Orchestrator can't apply jobs:**
```bash
kubectl -n geo-workflows get sa,role,rolebinding | grep cng-datasets-workflow
```

**Hex pods run out of memory:** lower `--cells-per-chunk` (vector) or raise `--chunk-resolution` / lower `--hex-workers` (raster), regenerate, delete the failed Job and re-apply.

**Pod stuck pending:**
```bash
kubectl -n geo-workflows describe pod <pod-name>
```

## Cleanup

```bash
kubectl delete -f my-dataset/workflow.yaml -f my-dataset/configmap.yaml
kubectl -n geo-workflows delete job my-dataset-setup-bucket my-dataset-convert my-dataset-plan \
  my-dataset-pmtiles my-dataset-hex my-dataset-repartition \
  my-dataset-repartition-parts my-dataset-repartition-join my-dataset-repartition-finish --ignore-not-found
```

## Armada Backend (Experimental)

[Armada](https://nrp.ai/documentation/userdocs/running/scheduling/) is the NRP's multi-cluster batch job scheduler. It provides fair-use queuing across namespaces and can schedule more jobs than the namespace pod limit allows by drip-feeding pods to the cluster as resources free up.

### When to Use Armada

- You need to **queue multiple dataset workflows** and have them scheduled fairly
- You want to **exceed the 200-pod cap** per workflow (Armada queues excess jobs)
- You want jobs visible in the [Armada Lookout dashboard](https://armada-lookout.nrp-nautilus.io)

### Prerequisites

Install `armadactl` from the [Armada releases page](https://github.com/armadaproject/armada/releases) and place the [`.armadactl.yaml`](https://nrp.ai/documentation/userdocs/running/scheduling/) config in your home directory.

### Generate Armada Workflow

Add `--backend armada` to any workflow command. `raster-workflow` and `mdim-workflow` also take `--backend auto`, which uses Armada only when the chunk count passes the ~200-pod guideline for one indexed Job. `--armada-queue` sets the queue, which defaults to the namespace.

```bash
# Vector workflow
hexbuild workflow \
  --dataset my-dataset \
  --source-url https://example.com/data.gpkg \
  --bucket public-my-dataset \
  --backend armada \
  --output-dir my-dataset/

# Raster workflow
hexbuild raster-workflow \
  --dataset my-raster \
  --source-url https://example.com/data.tif \
  --bucket public-my-raster \
  --backend armada \
  --output-dir my-raster/
```

This generates the standard k8s Job YAMLs **plus** `armada-*.yaml` files in Armada submission format.

### Submit to Armada

Submit each step in order, waiting for completion between steps:

```bash
armadactl submit my-dataset/armada-my-dataset-setup-bucket.yaml
# wait for completion in Lookout UI
armadactl submit my-dataset/armada-my-dataset-convert.yaml
# wait for completion
armadactl submit my-dataset/armada-my-dataset-plan.yaml
# wait for completion, then write the hex jobs from the plan
hexbuild armada-hex my-dataset/armada-my-dataset-hex.json
armadactl submit my-dataset/armada-my-dataset-hex-0000.yaml   # and each batch it lists
# wait for completion (this is the long parallel step)
armadactl submit my-dataset/armada-my-dataset-repartition.yaml
```

Generation prints the exact order for your build. Monitor progress in your
Armada server's Lookout UI (`armada_lookout_url` in the profile; NRP's is
https://armada-lookout.nrp-nautilus.io).

### Hex jobs from the plan

A planned vector build's chunk count is decided by its plan step, after
convert. On k8s the orchestrator sizes the hex Job to the plan. Armada files
are written ahead of time, so generation leaves the hex step out and writes
`armada-<name>-hex.json` instead. After the plan job succeeds,
`hexbuild armada-hex <that file>` reads the plan's chunk count from S3 and
writes exactly that many hex jobs. It reads through the profile's public
endpoint, signed when `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` are set.
Where the plan can't be read from your machine, pass `--chunks N` from the
`Chunks:` line of the plan job's log.

There is no 200-chunk cap on Armada by default, so a large source is cut into
the small chunks the plan chooses rather than 200 large ones that need large
pods. A build with fixed `--chunk-size` writes its hex jobs at generation.

Any step with more than 500 jobs is written as numbered batch files
(`armada-<name>-hex-0000.yaml`, `-0001`, ...), all in one job set, so each file
stays small enough for the submit API and for git. `armada-hex --batch-size`
changes the size. Batching is only about message size: submit every batch at
once. Armada paces queued jobs by cluster capacity itself; on the regrid build
it ran 8,650 queued hex jobs at 50–96 active pods with no failures.

Armada counts CPU and memory but not the kubelet's pod slots. Many small pods
can fill a node's `max-pods` (110 by default) and sit `Pending` with "Too many
pods" while CPU and memory are free. That is a cluster setting, not something
the generator can change; cirrus raised it to 250.

### How It Works

- **Single-pod steps** (setup-bucket, convert, pmtiles, repartition) become one Armada job each
- **Indexed parallel steps** (hex) are expanded into N individual Armada jobs (one per chunk), each with the chunk index baked into the command, in batch files of up to 500. For vector workflows N is the plan's chunk count; for raster workflows, one per H3 h0 region the build covers — 122 by default, or the length of `--h0-subset` — or one per chunk at `--chunk-resolution`
- Converted jobs run at the **non-preemptible `armada-default`** priority class (see below)
- All existing k8s Job YAMLs are still generated alongside the Armada files, so you can switch between backends without regenerating

### Priority Class and Retries

Conversion reads the k8s podSpec (`spec.template.spec`), so **Job-level retry settings do not
survive it** — `backoffLimit`, `backoffLimitPerIndex` and `maxFailedIndexes` are dropped, and
Armada has no per-job equivalent (retries are a server-side setting). Generation warns when a
real retry budget is discarded.

That is why converted jobs default to the non-preemptible `armada-default` rather than
`armada-preemptible`: a preempted Armada job is
[not automatically rescheduled](https://nrp.ai/documentation/userdocs/running/scheduling/), so a
preemptible long job with no retries loses its whole unit of work. The k8s `opportunistic` class
is deliberately *not* mapped onto `armada-preemptible` for the same reason — an opportunistic pod
is preempted but recreated by its Job controller, which the Armada equivalent would not be.

Choose the class explicitly with `--armada-priority-class`, which accepts a shorthand or a literal
class name:

```bash
hexbuild workflow ... --backend armada --armada-priority-class preemptible
```

| Shorthand | Armada class | Preemptible? | Priority |
|---|---|---|---|
| `default` (default) | `armada-default` | no | 100 |
| `preemptible` | `armada-preemptible` | yes | 50 |
| `high` | `armada-high-priority` | no | 1000 |

Preemptible is the right choice once the unit of work is small enough that losing one to a
preemption is cheap. The converter currently reproduces the *shape* of the k8s job it reads — one
Armada job per completion, at the same cpu/memory/runtime — so units are as large as the k8s ones.
For rasters, `--chunk-resolution` makes them small: each h0 cell splits into its descendants.

Generation refuses an Armada pod larger than 16 cores or 32Gi, the size NRP's Armada nodes can schedule. Lower the pod's memory, for example with `--chunk-resolution` or `--max-hex-memory`, rather than raising the cap.

### Differences from Standard k8s Backend

| Aspect | `--backend k8s` (default) | `--backend armada` |
|--------|--------------------------|-------------------|
| Submission | `kubectl apply` | `armadactl submit` |
| Orchestration | Automated (workflow pod) | Manual (submit steps in order) |
| Parallel hex jobs | Single k8s Indexed Job | N individual Armada jobs |
| Pod limit | Bounded by namespace quota | Armada queues excess jobs |
| Monitoring | `kubectl logs` | Lookout UI |
| Priority class | omitted (default priority) | `armada-default` (set with `--armada-priority-class`) |
| Retry on failure | Job-level `backoffLimit` | none (dropped in conversion) |

## Advanced Usage

### Custom Resource Limits

Edit individual job YAML files:

```yaml
resources:
  requests:
    cpu: "2"
    memory: "8Gi"
  limits:
    cpu: "4"
    memory: "16Gi"
```

### Multiple Datasets

The generic RBAC can be shared:

```bash
# Apply RBAC once
kubectl apply -f workflow-rbac.yaml

# Run multiple datasets
kubectl apply -f dataset1/workflow.yaml
kubectl apply -f dataset2/workflow.yaml
```

Each dataset gets its own ConfigMap holding its step manifests.

## Design Rationale

### Why a ConfigMap?
- The orchestrator reads the step manifests from inside the cluster, with no git checkout or volume to populate
- `kubectl apply` of two files starts a build, and re-applying is safe

### Why generic RBAC?
- One ServiceAccount per namespace
- Consistent permissions
- No per-dataset RBAC proliferation
