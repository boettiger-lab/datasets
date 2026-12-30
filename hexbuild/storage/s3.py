"""
S3 bucket management utilities.

Tools for creating, configuring, and managing S3 buckets for
public dataset distribution.
"""

from typing import Optional, List
import json
import os


# Response headers a browser must be allowed to read cross-origin for
# HTTP Range-based rendering — PMTiles tile fetches and COG byte-range reads.
# Accept-Ranges and Content-Range are NOT CORS-safelisted, so without explicit
# exposure a JS client cannot see them and range reads fail silently even
# though `curl` works (issues #35, #79, #87). Defined once and shared by both
# CORS code paths (S3Manager.configure_cors and setup_public_bucket) so the two
# can never drift apart again.
CORS_EXPOSE_HEADERS = [
    "ETag",
    "Content-Length",
    "Content-Type",
    "Accept-Ranges",
    "Content-Range",
]


# The endpoint configure_s3_credentials uses when AWS_S3_ENDPOINT is unset.
DEFAULT_S3_ENDPOINT = "s3-west.nrp-nautilus.io"


def s3_endpoint() -> str:
    """The S3 endpoint the job's credentials belong to.

    ``AWS_S3_ENDPOINT``, or NRP's public endpoint when it is unset or empty.
    Never empty: DuckDB reads an empty ENDPOINT as AWS's, which would send
    the job's key to a provider it does not belong to (#384).
    """
    endpoint = (os.getenv("AWS_S3_ENDPOINT") or "").strip()
    return endpoint or DEFAULT_S3_ENDPOINT


def configure_s3_credentials(con) -> None:
    """
    Configure S3 credentials for DuckDB using environment variables.

    Every DuckDB connection that reads or writes ``s3://`` must call this.
    A connection without its own S3 secret falls back to DuckDB's defaults,
    which take ``AWS_ACCESS_KEY_ID`` from the environment and send it to
    AWS (#384). ``tests/test_s3_secret_endpoint.py`` checks every
    ``duckdb.connect`` in the package for this.

    Args:
        con: DuckDB connection to configure
    """
    # Install and load httpfs extension for S3/HTTP access FIRST
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")

    # Enable large buffer size for complex geometries
    con.execute("SET arrow_large_buffer_size=true")

    key = os.getenv("AWS_ACCESS_KEY_ID", "")
    secret = os.getenv("AWS_SECRET_ACCESS_KEY", "")
    endpoint = s3_endpoint()
    region = os.getenv("AWS_REGION", "us-east-1")
    use_ssl = os.getenv("AWS_HTTPS", "TRUE")
    url_style = os.getenv("AWS_VIRTUAL_HOSTING", "FALSE")

    # Convert TRUE/FALSE strings to path/vhost
    if url_style.upper() == "FALSE":
        url_style = "path"
    else:
        url_style = "vhost"

    # Always create secret, even for anonymous/public access (empty key/secret)
    # USE_SSL must be a string, not boolean!
    query = f"""
    CREATE OR REPLACE SECRET s3_secret (
        TYPE S3,
        KEY_ID '{key}',
        SECRET '{secret}',
        USE_SSL '{use_ssl}',
        ENDPOINT '{endpoint}',
        URL_STYLE '{url_style}',
        REGION '{region}'
    );
    """
    con.execute(query)


class S3Manager:
    """
    Manage S3 buckets for dataset storage.

    Handles bucket creation, CORS configuration, and public access setup.
    """

    def __init__(
        self,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        endpoint_url: Optional[str] = None,
        region: str = "us-west-2",
    ):
        """
        Initialize S3 manager.

        Args:
            access_key: AWS access key ID
            secret_key: AWS secret access key
            endpoint_url: S3-compatible endpoint URL (for non-AWS providers)
            region: AWS region
        """
        self.access_key = access_key
        self.secret_key = secret_key
        self.endpoint_url = endpoint_url
        self.region = region
        self._client = None

    @property
    def client(self):
        """Get or create boto3 S3 client."""
        if self._client is None:
            import boto3
            self._client = boto3.client(
                's3',
                aws_access_key_id=self.access_key,
                aws_secret_access_key=self.secret_key,
                endpoint_url=self.endpoint_url,
                region_name=self.region,
            )
        return self._client

    def create_bucket(self, bucket_name: str, public: bool = False) -> str:
        """
        Create an S3 bucket.

        Args:
            bucket_name: Name for the bucket
            public: Whether to configure for public read access

        Returns:
            Bucket name
        """
        # Placeholder - to be implemented with boto3
        raise NotImplementedError("Bucket creation to be implemented")

    def configure_cors(
        self,
        bucket_name: str,
        allowed_origins: Optional[List[str]] = None,
        allowed_methods: Optional[List[str]] = None,
    ):
        """
        Configure CORS for a bucket.

        Args:
            bucket_name: Bucket name
            allowed_origins: List of allowed origins (default: ["*"])
            allowed_methods: List of allowed methods (default: ["GET", "HEAD"])
        """
        if allowed_origins is None:
            allowed_origins = ["*"]
        if allowed_methods is None:
            allowed_methods = ["GET", "HEAD"]

        cors_configuration = {
            'CORSRules': [{
                'AllowedOrigins': allowed_origins,
                'AllowedMethods': allowed_methods,
                'AllowedHeaders': ['*'],
                'ExposeHeaders': CORS_EXPOSE_HEADERS,
                'MaxAgeSeconds': 3600
            }]
        }

        self.client.put_bucket_cors(
            Bucket=bucket_name,
            CORSConfiguration=cors_configuration
        )
        print(f"CORS configured for bucket: {bucket_name}")

    def set_public_read(self, bucket_name: str):
        """
        Configure bucket for public read access.

        Args:
            bucket_name: Bucket name
        """
        policy = {
            "Version": "2012-10-17",
            "Statement": [{
                "Sid": "PublicReadGetObject",
                "Effect": "Allow",
                "Principal": "*",
                "Action": "s3:GetObject",
                "Resource": f"arn:aws:s3:::{bucket_name}/*"
            }]
        }

        self.client.put_bucket_policy(
            Bucket=bucket_name,
            Policy=json.dumps(policy)
        )
        print(f"Public read access enabled for bucket: {bucket_name}")


def configure_bucket_cors(
    bucket_name: str,
    endpoint_url: Optional[str] = None,
    **kwargs
):
    """
    Convenience function to configure CORS for a bucket.

    Args:
        bucket_name: Bucket name
        endpoint_url: S3-compatible endpoint URL
        **kwargs: Additional arguments passed to S3Manager
    """
    manager = S3Manager(endpoint_url=endpoint_url, **kwargs)
    manager.configure_cors(bucket_name)


def create_public_bucket(
    bucket_name: str,
    endpoint_url: Optional[str] = None,
    **kwargs
) -> str:
    """
    Create a publicly accessible S3 bucket.

    Args:
        bucket_name: Name for the bucket
        endpoint_url: S3-compatible endpoint URL
        **kwargs: Additional arguments passed to S3Manager

    Returns:
        Bucket name
    """
    manager = S3Manager(endpoint_url=endpoint_url, **kwargs)
    return manager.create_bucket(bucket_name, public=True)
