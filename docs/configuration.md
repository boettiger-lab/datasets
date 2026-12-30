# Configuration

Configure credentials and settings for cloud storage and processing.

## Cluster Configuration

All cluster-specific values in generated Kubernetes job specs default to NRP Nautilus. Every flag has a default equal to the current hardcoded value, so existing commands continue to produce identical YAML without any changes.

### Available Settings

| Setting | Default (NRP Nautilus) | Description |
|---------|----------------------|-------------|
| `s3_endpoint` | `rook-ceph-rgw-nautiluss3.rook` | Internal S3 endpoint injected into every job pod as `AWS_S3_ENDPOINT` |
| `s3_https` | `false` | Whether pods reach `s3_endpoint` over https (`AWS_HTTPS`). NRP's internal endpoint is plain http; a store with only an https endpoint needs `true` |
| `s3_public_endpoint` | `s3-west.nrp-nautilus.io` | Public https endpoint. Generation reads `s3://` sources through it, signed when local S3 credentials are set and anonymously otherwise; jobs use it (`AWS_PUBLIC_ENDPOINT`) as the fallback for a source their own credentials can't read |
| `s3_secret_name` | `aws` | Kubernetes secret providing `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` |
| `rclone_secret_name` | `rclone-config` | Kubernetes secret providing the rclone configuration file |
| `rclone_remote` | `nrp` | Rclone remote name for every upload and localization, in shell steps and (as `CNG_RCLONE_REMOTE`) in the Python steps |
| `namespace` | `geo-workflows` | Namespace the jobs run in, and the default Armada queue |
| `priority_class` | `""` (omitted) | Kubernetes `priorityClassName`. Omitted means default priority; `opportunistic` is for short, interruptible work only |
| `short_unit_priority_class` | `opportunistic` in the `nrp` profile and with no profile; `""` in any profile that leaves it out | Priority class for the hex Job of a raster or mdim build chunked below h0 (`--chunk-resolution`), whose pods each run for minutes. Used only when neither `--priority-class` nor `priority_class` names a class, and only on the k8s backend. A profile must set it to inherit it, because a class the cluster lacks fails every pod at admission |
| `node_affinity` | `gpu-avoid` | `gpu-avoid` gives default-priority pods a *preferred* rule against NRP's GPU nodes and opportunistic pods none, since GPU users preempt them (#421); `none` omits affinity entirely |
| `node_selector` | none | Map of node labels written as every pod's `nodeSelector`, e.g. `{kubernetes.io/arch: amd64}`. Off NRP, use it with `node_affinity: none`: the GPU-avoidance label can be on every node of another cluster |
| `public_bucket` | `true` | `true` adds the setup-bucket step, which makes the bucket public-read and sets CORS. `false` leaves the step out of the files, the ConfigMap and the run order; the bucket must already exist |
| `armada_queue` | the namespace | Armada queue for `--backend armada` or `auto` |
| `armada_max_cpu`, `armada_max_memory` | `16`, `32Gi` | Largest Armada pod the cluster admits; generation refuses a bigger one. Empty turns the check off |
| `armada_lookout_url` | `https://armada-lookout.nrp-nautilus.io` | Armada web UI printed after generating an Armada workflow. Empty prints nothing |
| `armada_chunks_per_job` | `8` in the `nrp` profile and with no profile; `1` in any profile that leaves it out | Hex chunks each Armada job runs in turn, for a raster or mdim fan-out chunked below h0 (#393). NRP rate-limits Armada pods and asks for jobs of 10+ minutes. `--chunks-per-job` overrides it, and is the only way to bundle vector or h0-level hex jobs |
| `armada_requeues_preempted` | `false` | Whether the Armada server requeues a preempted job. NRP's does not, and the generator warns that a preemptible unit is lost when preempted; set `true` on a server that requeues |

### Profile Files (recommended for repeated use)

A profile is a YAML file containing cluster-specific values. Use `--profile` to load one; explicit flags override individual profile values.

**Built-in profiles** ship with the package:

| Name | Cluster |
|------|---------|
| `nrp` | NRP Nautilus (default when no profile is given) |

**Resolution order** for `--profile <name>`:
1. Treat as a file path if it ends in `.yaml`/`.yml` or contains `/`
2. `~/.config/cng-datasets/profiles/<name>.yaml`
3. Built-in package profiles

#### Writing a custom profile

```yaml
# ~/.config/cng-datasets/profiles/my-cluster.yaml
name: my-cluster          # display-only, not used by the tool
s3_endpoint: minio.my-cluster.svc.cluster.local
s3_public_endpoint: minio.my-cluster.io
s3_secret_name: minio-credentials
rclone_secret_name: minio-rclone-config
rclone_remote: minio
priority_class: ""        # omit priorityClassName
node_affinity: none       # omit node affinity
s3_https: true            # the pods' endpoint is https
public_bucket: false      # private bucket: no setup-bucket step
node_selector:            # replaces node_affinity off NRP
  kubernetes.io/arch: amd64
```

`s3://` sources are read with the job's own credentials through `s3_endpoint`
(GDAL `/vsis3/`, DuckDB httpfs), which is what a private bucket needs, and fall
back to anonymous https on `s3_public_endpoint` for a public bucket those
credentials don't cover.

#### Using a profile via CLI

```bash
# Use a named profile from ~/.config/cng-datasets/profiles/
cng-datasets workflow \
  --dataset redlining \
  --source-url https://example.com/data.gpkg \
  --bucket public-redlining \
  --profile my-cluster

# Or pass a path directly
cng-datasets workflow \
  --dataset redlining \
  --source-url https://example.com/data.gpkg \
  --bucket public-redlining \
  --profile ./profiles/my-cluster.yaml

# Override a single field from the profile
cng-datasets workflow \
  --dataset redlining \
  --source-url https://example.com/data.gpkg \
  --bucket public-redlining \
  --profile my-cluster \
  --s3-secret-name redlining-specific-creds
```

### CLI Flags

Pass any combination of flags without a profile for one-off overrides:

```bash
# NRP Nautilus (default — no flags needed)
cng-datasets workflow \
  --dataset redlining \
  --source-url https://example.com/data.gpkg \
  --bucket public-redlining

# MinIO on a private cluster (all flags)
cng-datasets workflow \
  --dataset redlining \
  --source-url https://example.com/data.gpkg \
  --bucket my-bucket \
  --s3-endpoint minio.my-cluster.svc.cluster.local \
  --s3-public-endpoint minio.my-cluster.io \
  --s3-secret-name minio-credentials \
  --rclone-secret-name minio-rclone-config \
  --rclone-remote minio \
  --priority-class "" \
  --node-affinity none
```

### Python API

The same `profile` parameter and per-field kwargs are available on `generate_dataset_workflow` and `generate_raster_workflow`:

```python
from cng_datasets.k8s import generate_dataset_workflow, load_profile, cluster_config_from_args

# Using a profile file
generate_dataset_workflow(
    dataset_name="redlining",
    source_urls="https://example.com/data.gpkg",
    bucket="my-bucket",
    output_dir="k8s/",
    profile="my-cluster",           # name or path
    s3_secret_name="per-bucket-key", # override one field
)

# Build a ClusterConfig programmatically
cfg = cluster_config_from_args(
    profile="my-cluster",
    s3_secret_name="per-bucket-key",  # non-None values win over profile
)

# Inspect a profile
values = load_profile("my-cluster")
print(values)
```

### ClusterConfig Dataclass

For direct programmatic use, `ClusterConfig` holds all settings with NRP defaults:

```python
from cng_datasets.k8s import ClusterConfig

# Default NRP config
cfg = ClusterConfig()

# Custom cluster (all fields explicit)
cfg = ClusterConfig(
    s3_endpoint="minio.my-cluster.svc.cluster.local",
    s3_public_endpoint="minio.my-cluster.io",
    s3_secret_name="minio-credentials",
    rclone_secret_name="minio-rclone-config",
    rclone_remote="minio",
    priority_class="",
    node_affinity="none",
)
```

### Per-Bucket Credential Scoping

By default all jobs in a namespace share a single `aws` secret. Use `--s3-secret-name` to point jobs at per-bucket credentials, limiting each job's S3 access to one bucket:

```bash
# 1. Create a scoped secret for this bucket (on NRP Ceph, generate a sub-user key
#    restricted to public-redlining; on AWS, use an IAM policy scoped to the bucket)
kubectl create secret generic s3-creds-redlining \
  --from-literal=AWS_ACCESS_KEY_ID=<bucket-key> \
  --from-literal=AWS_SECRET_ACCESS_KEY=<bucket-secret> \
  -n geo-workflows

# 2. Generate workflow using that scoped secret
cng-datasets workflow \
  --dataset redlining \
  --source-url https://example.com/data.gpkg \
  --bucket public-redlining \
  --s3-secret-name s3-creds-redlining \
  --output-dir k8s/
```

Each job pod now carries only the credentials for `public-redlining`. A misconfigured or compromised job cannot access other buckets in the namespace.

## S3 Credentials

The toolkit supports multiple authentication methods for S3 access.

### Environment Variables

Set AWS credentials as environment variables:

```bash
export AWS_ACCESS_KEY_ID="your-access-key"
export AWS_SECRET_ACCESS_KEY="your-secret-key"
export AWS_DEFAULT_REGION="us-west-2"
```

### Using cng.utils

If you have the `cng` package installed:

```python
from cng.utils import set_secrets, setup_duckdb_connection

con = setup_duckdb_connection()
set_secrets(con)
```

### Manual Configuration

Pass credentials directly to processors:

```python
from cng_datasets.vector import H3VectorProcessor

processor = H3VectorProcessor(
    input_url="s3://bucket/input.parquet",
    output_url="s3://bucket/output/",
    read_credentials={
        "key": "ACCESS_KEY",
        "secret": "SECRET_KEY",
        "region": "us-west-2"
    },
    write_credentials={
        "key": "ACCESS_KEY",
        "secret": "SECRET_KEY",
        "region": "us-west-2"
    }
)
```

### Kubernetes Secrets

For Kubernetes workflows, use secrets:

```bash
# Create secret
kubectl create secret generic aws-credentials \
  --from-literal=AWS_ACCESS_KEY_ID=your-key \
  --from-literal=AWS_SECRET_ACCESS_KEY=your-secret \
  -n geo-workflows

# Reference in job
env:
  - name: AWS_ACCESS_KEY_ID
    valueFrom:
      secretKeyRef:
        name: aws-credentials
        key: AWS_ACCESS_KEY_ID
  - name: AWS_SECRET_ACCESS_KEY
    valueFrom:
      secretKeyRef:
        name: aws-credentials
        key: AWS_SECRET_ACCESS_KEY
```

## Rclone Configuration

Configure rclone for syncing between cloud providers.

### Configuration File

Create `~/.config/rclone/rclone.conf`:

```ini
[aws]
type = s3
provider = AWS
access_key_id = your-access-key
secret_access_key = your-secret-key
region = us-west-2

[cloudflare]
type = s3
provider = Cloudflare
access_key_id = your-r2-access-key
secret_access_key = your-r2-secret-key
endpoint = https://your-account-id.r2.cloudflarestorage.com
```

### Python API

```python
from cng_datasets.storage import RcloneSync

# Use default config
syncer = RcloneSync()

# Or specify custom config
syncer = RcloneSync(config_path="/path/to/rclone.conf")

# Sync between remotes
syncer.sync(
    source="aws:public-dataset/",
    destination="cloudflare:public-dataset/"
)
```

### Command-Line

```bash
cng-datasets storage sync \
    --source aws:bucket/data \
    --destination cloudflare:bucket/data
```

## Bucket CORS Configuration

Configure CORS for public bucket access:

```python
from cng_datasets.storage import configure_bucket_cors

configure_bucket_cors(
    bucket_name="my-public-bucket",
    endpoint_url="https://s3.amazonaws.com"
)
```

Or use command-line:

```bash
cng-datasets storage cors \
    --bucket my-public-bucket \
    --endpoint https://s3.amazonaws.com
```

## Docker Configuration

### Build Custom Image

```dockerfile
FROM ghcr.io/boettiger-lab/datasets:latest

# Add custom dependencies
RUN pip install my-package

# Copy custom scripts
COPY scripts/ /app/
```

### Mount Credentials

```bash
# Mount AWS credentials
docker run --rm \
  -v ~/.aws:/root/.aws:ro \
  -v $(pwd):/data \
  ghcr.io/boettiger-lab/datasets:latest \
  cng-datasets raster --input /data/input.tif

# Use environment variables
docker run --rm \
  -e AWS_ACCESS_KEY_ID \
  -e AWS_SECRET_ACCESS_KEY \
  -v $(pwd):/data \
  ghcr.io/boettiger-lab/datasets:latest \
  cng-datasets raster --input /data/input.tif
```

## GDAL Configuration

For raster processing with GDAL:

### Virtual File Systems

Use `/vsis3/` for direct S3 access:

```python
from cng_datasets.raster import RasterProcessor

processor = RasterProcessor(
    input_path="/vsis3/bucket/data.tif",  # Direct S3 access
    output_cog_path="s3://bucket/output.tif",
)
```

### GDAL Options

Configure GDAL behavior:

```python
import os

# Set GDAL options
os.environ["GDAL_DISABLE_READDIR_ON_OPEN"] = "EMPTY_DIR"
os.environ["CPL_VSIL_CURL_ALLOWED_EXTENSIONS"] = ".tif,.tiff"
os.environ["GDAL_HTTP_MAX_RETRY"] = "3"
os.environ["GDAL_HTTP_RETRY_DELAY"] = "5"
```

## Performance Tuning

### Memory Settings

```python
# Vector processing
processor = H3VectorProcessor(
    input_url="s3://bucket/data.parquet",
    output_url="s3://bucket/output/",
    chunk_size=100,  # Reduce for memory-constrained environments
    intermediate_chunk_size=5,
)

# Raster processing
from cng_datasets.raster import RasterProcessor

processor = RasterProcessor(
    input_path="data.tif",
    blocksize=256,  # Smaller tiles for less memory
)
```

### Parallelism

```bash
# Kubernetes job parallelism
cng-datasets workflow \
  --dataset my-dataset \
  --max-parallelism 50  # Adjust based on cluster capacity
```

### Compression

```python
# Hex parquet is always written with ZSTD compression.

# COG compression (default "deflate")
processor = RasterProcessor(
    input_path="data.tif",
    output_cog_path="s3://bucket/output.tif",
    compression="zstd",  # or "deflate", "lzw"
)
```
