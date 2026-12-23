"""Profile settings that used to be hardwired to NRP (#373).

A private build on another cluster and store (an https-only endpoint, a
private bucket, another rclone remote, another Armada server) has to be
expressible in a profile, and generating its YAML must not need GDAL.
"""

import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

import cng_datasets.k8s.workflows as wf
from cng_datasets.k8s import ClusterConfig, generate_dataset_workflow
from cng_datasets.k8s.armada import _warn_dropped_retry_settings
from cng_datasets.storage.rclone import rclone_remote
from cng_datasets.vector import convert_to_parquet as ctp

FIXTURE_URL = "https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg"
S3_ENV = ("AWS_S3_ENDPOINT", "AWS_PUBLIC_ENDPOINT", "AWS_ACCESS_KEY_ID",
          "AWS_SECRET_ACCESS_KEY", "AWS_HTTPS", "CNG_RCLONE_REMOTE")


@pytest.fixture
def clean_s3_env(monkeypatch):
    for name in S3_ENV:
        monkeypatch.delenv(name, raising=False)
    # Held here because tests replace ctp._stat_vsis3 with a stub.
    stat = ctp._stat_vsis3
    stat.cache_clear()
    yield monkeypatch
    stat.cache_clear()


def _profile(tmp_path, **values):
    path = tmp_path / "private.profile.yaml"
    path.write_text(yaml.safe_dump({"name": "private-office", **values}))
    return str(path)


def _env(job):
    containers = job["spec"]["template"]["spec"]["containers"]
    return {e["name"]: e.get("value") for e in containers[0]["env"]}


def _jobs(out_dir):
    """The step Jobs, not the orchestrator (workflow.yaml), which only runs kubectl."""
    for f in sorted(Path(out_dir).glob("*.yaml")):
        if f.name == "workflow.yaml":
            continue
        # workflow-rbac.yaml holds several documents.
        for doc in yaml.safe_load_all(f.read_text()):
            if isinstance(doc, dict) and doc.get("kind") == "Job":
                yield f.name, doc


class TestS3Https:
    @pytest.mark.timeout(10)
    def test_default_is_http_like_nrp(self, tmp_path):
        generate_dataset_workflow(dataset_name="https-test", source_url=FIXTURE_URL,
                                  bucket="b", output_dir=str(tmp_path))
        for name, job in _jobs(tmp_path):
            assert _env(job)["AWS_HTTPS"] == "false", name

    @pytest.mark.timeout(10)
    def test_profile_sets_https_on_every_job(self, tmp_path):
        out = tmp_path / "out"
        generate_dataset_workflow(dataset_name="https-test", source_url=FIXTURE_URL,
                                  bucket="b", output_dir=str(out),
                                  profile=_profile(tmp_path, s3_https=True))
        jobs = list(_jobs(out))
        assert jobs
        for name, job in jobs:
            assert _env(job)["AWS_HTTPS"] == "true", name

    @pytest.mark.parametrize("written, expected", [
        ("true", True), ("True", True), ("yes", True), ("false", False), ("no", False),
    ])
    def test_string_values_read_as_booleans(self, written, expected):
        assert ClusterConfig(s3_https=written).s3_https is expected
        assert ClusterConfig(armada_requeues_preempted=written).armada_requeues_preempted is expected


class TestRcloneRemote:
    @pytest.mark.timeout(10)
    def test_profile_remote_reaches_python_steps(self, tmp_path):
        out = tmp_path / "out"
        generate_dataset_workflow(dataset_name="remote-test", source_url=FIXTURE_URL,
                                  bucket="b", output_dir=str(out),
                                  profile=_profile(tmp_path, rclone_remote="office"))
        for name, job in _jobs(out):
            assert _env(job)["CNG_RCLONE_REMOTE"] == "office", name

    def test_helper_reads_env(self, clean_s3_env):
        assert rclone_remote() == "nrp"
        clean_s3_env.setenv("CNG_RCLONE_REMOTE", "office")
        assert rclone_remote() == "office"

    def test_upload_uses_profile_remote(self, clean_s3_env, monkeypatch):
        clean_s3_env.setenv("CNG_RCLONE_REMOTE", "office")
        run = MagicMock(return_value=MagicMock(returncode=0))
        monkeypatch.setattr(ctp.subprocess, "run", run)
        ctp.upload_to_s3("/tmp/x.parquet", "s3://bucket/x.parquet", verbose=False)
        assert run.call_args[0][0][3] == "office:bucket/x.parquet"

    def test_raster_merge_uses_profile_remote(self, clean_s3_env):
        from cng_datasets.raster.merge import _rclone_dest
        clean_s3_env.setenv("CNG_RCLONE_REMOTE", "office")
        assert _rclone_dest("s3://bucket/a/hex/") == "office:bucket/a/hex"


class TestPmtilesReadsSigned:
    @pytest.mark.timeout(10)
    def test_reads_geoparquet_with_vsis3_not_public_url(self, tmp_path):
        generate_dataset_workflow(dataset_name="tiles-test", source_url=FIXTURE_URL,
                                  bucket="private-b", output_dir=str(tmp_path),
                                  s3_public_endpoint="s3.example.org")
        job = yaml.safe_load((tmp_path / "tiles-test-pmtiles.yaml").read_text())
        script = job["spec"]["template"]["spec"]["containers"][0]["command"][-1]
        assert "/vsis3/private-b/tiles-test.parquet" in script
        assert "s3.example.org" not in script


class TestGenerationCommand:
    @pytest.mark.timeout(10)
    def test_configmap_records_given_command(self, tmp_path):
        cmd = "cng-datasets workflow --dataset gc --profile p.yaml --backend armada --layer L"
        generate_dataset_workflow(dataset_name="gc", source_url=FIXTURE_URL, bucket="b",
                                  output_dir=str(tmp_path), generation_command=cmd)
        assert f"# Generation command: {cmd}\n" in (tmp_path / "configmap.yaml").read_text()

    @pytest.mark.timeout(10)
    def test_cli_records_full_argv(self, tmp_path, monkeypatch):
        from cng_datasets import cli
        out = tmp_path / "out"
        argv = ["cng-datasets", "workflow", "--dataset", "gc",
                "--source-url", FIXTURE_URL, "--bucket", "b",
                "--expect-features", "5", "--max-completions", "50",
                "--hex-memory", "16Gi", "--output-dir", str(out)]
        monkeypatch.setattr(sys, "argv", argv)
        cli.main()
        text = (out / "configmap.yaml").read_text()
        for flag in ("--expect-features 5", "--max-completions 50", "--hex-memory 16Gi"):
            assert flag in text


class TestArmadaServerText:
    @pytest.mark.timeout(10)
    def test_lookout_url_comes_from_profile(self, tmp_path, capsys):
        out = tmp_path / "out"
        generate_dataset_workflow(dataset_name="lk", source_url=FIXTURE_URL, bucket="b",
                                  output_dir=str(out), backend="armada",
                                  profile=_profile(tmp_path, armada_lookout_url="https://lookout.example.org"))
        printed = capsys.readouterr().out
        assert "Monitor at: https://lookout.example.org" in printed
        assert "nrp-nautilus" not in printed.split("Monitor at:")[-1]

    @pytest.mark.timeout(10)
    def test_empty_lookout_url_prints_nothing(self, tmp_path, capsys):
        out = tmp_path / "out"
        generate_dataset_workflow(dataset_name="lk", source_url=FIXTURE_URL, bucket="b",
                                  output_dir=str(out), backend="armada",
                                  profile=_profile(tmp_path, armada_lookout_url=""))
        assert "Monitor at:" not in capsys.readouterr().out

    def test_requeueing_server_drops_the_lost_unit_warning(self, capsys):
        job = {"metadata": {"name": "j"}, "spec": {"backoffLimit": 3}}
        _warn_dropped_retry_settings(job, "armada-preemptible")
        assert "not rescheduled" in capsys.readouterr().out
        _warn_dropped_retry_settings(job, "armada-preemptible", requeues_preempted=True)
        printed = capsys.readouterr().out
        assert "Dropping" in printed and "not rescheduled" not in printed


class TestGenerationReadsS3ThroughProfile:
    def test_without_credentials_uses_profile_public_endpoint(self, clean_s3_env):
        cfg = ClusterConfig(s3_public_endpoint="s3.example.org")
        assert wf._gdal_source_candidates("s3://b/k.gdb", cfg) == [
            ("/vsicurl/https://s3.example.org/b/k.gdb", None)]

    def test_with_credentials_tries_signed_first(self, clean_s3_env):
        clean_s3_env.setenv("AWS_ACCESS_KEY_ID", "id")
        clean_s3_env.setenv("AWS_SECRET_ACCESS_KEY", "secret")
        cfg = ClusterConfig(s3_public_endpoint="s3.example.org")
        (signed, env), public = wf._gdal_source_candidates("s3://b/k.gdb", cfg)
        assert signed == "/vsis3/b/k.gdb"
        assert env["AWS_S3_ENDPOINT"] == "s3.example.org"
        assert env["AWS_HTTPS"] == "YES"
        assert public == ("/vsicurl/https://s3.example.org/b/k.gdb", None)

    def test_count_falls_back_to_public_read(self, clean_s3_env, monkeypatch):
        clean_s3_env.setenv("AWS_ACCESS_KEY_ID", "id")
        clean_s3_env.setenv("AWS_SECRET_ACCESS_KEY", "secret")
        calls = []

        def fake_run(cmd, **kwargs):
            calls.append(cmd[2])
            if cmd[2].startswith("/vsis3/"):
                raise subprocess.CalledProcessError(1, cmd)
            return MagicMock(stdout="Layer name: L\nFeature Count: 7\n")

        monkeypatch.setattr(subprocess, "run", fake_run)
        cfg = ClusterConfig(s3_public_endpoint="s3.example.org")
        assert wf._count_single_source("s3://b/k.gdb", "L", config=cfg) == 7
        assert calls == ["/vsis3/b/k.gdb", "/vsicurl/https://s3.example.org/b/k.gdb"]


class TestConvertReadsS3:
    def test_signed_read_when_job_credentials_can(self, clean_s3_env, monkeypatch):
        clean_s3_env.setenv("AWS_S3_ENDPOINT", "s3.example.org")
        clean_s3_env.setenv("AWS_ACCESS_KEY_ID", "id")
        monkeypatch.setattr(ctp, "_stat_vsis3", lambda *a: True)
        assert ctp.to_gdal_readable("s3://b/x.csv") == "/vsis3/b/x.csv"

    def test_public_fallback_uses_public_endpoint(self, clean_s3_env, monkeypatch):
        clean_s3_env.setenv("AWS_S3_ENDPOINT", "s3.example.org")
        clean_s3_env.setenv("AWS_ACCESS_KEY_ID", "id")
        clean_s3_env.setenv("AWS_PUBLIC_ENDPOINT", "public.example.org")
        monkeypatch.setattr(ctp, "_stat_vsis3", lambda *a: False)
        assert ctp.to_gdal_readable("s3://b/x.geojson") == \
            "/vsicurl/https://public.example.org/b/x.geojson"

    def test_no_job_settings_keeps_nrp_public_default(self, clean_s3_env):
        assert ctp.to_gdal_readable("s3://b/x.geojson") == \
            "/vsicurl/https://s3-west.nrp-nautilus.io/b/x.geojson"

    def test_duckdb_signed_read_keeps_s3_and_configures(self, clean_s3_env, monkeypatch):
        clean_s3_env.setenv("AWS_S3_ENDPOINT", "s3.example.org")
        clean_s3_env.setenv("AWS_ACCESS_KEY_ID", "id")
        monkeypatch.setattr(ctp, "_stat_vsis3", lambda *a: True)
        configure = MagicMock()
        monkeypatch.setattr(ctp, "configure_s3_credentials", configure)
        con = object()
        assert ctp.duckdb_readable(con, "s3://b/x.parquet") == "s3://b/x.parquet"
        configure.assert_called_once_with(con)

    def test_duckdb_public_fallback(self, clean_s3_env, monkeypatch):
        configure = MagicMock()
        monkeypatch.setattr(ctp, "configure_s3_credentials", configure)
        assert ctp.duckdb_readable(object(), "s3://b/x.csv") == \
            "https://s3-west.nrp-nautilus.io/b/x.csv"
        configure.assert_not_called()


@pytest.mark.timeout(60)
def test_workflow_generation_needs_no_gdal(tmp_path):
    """`workflow` only writes YAML, so it must run where GDAL isn't installed."""
    script = f"""
import sys
sys.modules["osgeo"] = None  # any `import osgeo` now raises ImportError
sys.argv = ["cng-datasets", "workflow", "--dataset", "nogdal",
            "--source-url", "s3://private-b/src.gdb", "--layer", "L",
            "--bucket", "private-b", "--h3-resolution", "10",
            "--expect-features", "1000", "--output-dir", {str(tmp_path)!r}]
from cng_datasets.cli import main
main()
"""
    # ogrinfo is not needed either: with it missing or failing, the count falls
    # back to --expect-features.
    result = subprocess.run([sys.executable, "-c", script], capture_output=True,
                            text=True, env={"PATH": "/nonexistent", "HOME": str(tmp_path)})
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "nogdal-hex.yaml").exists()


class TestPrivateBucket:
    @pytest.mark.timeout(10)
    def test_public_default_keeps_setup_bucket(self, tmp_path):
        generate_dataset_workflow(dataset_name="pub", source_url=FIXTURE_URL,
                                  bucket="b", output_dir=str(tmp_path))
        assert (tmp_path / "pub-setup-bucket.yaml").exists()
        assert "pub-setup-bucket.yaml" in yaml.safe_load(
            (tmp_path / "configmap.yaml").read_text())["data"]

    @pytest.mark.timeout(10)
    def test_private_bucket_drops_setup_bucket_everywhere(self, tmp_path, capsys):
        out = tmp_path / "out"
        out.mkdir()
        # A file left from an earlier, public generation must not survive.
        (out / "priv-setup-bucket.yaml").write_text("stale")
        generate_dataset_workflow(dataset_name="priv", source_url=FIXTURE_URL,
                                  bucket="b", output_dir=str(out), backend="armada",
                                  profile=_profile(tmp_path, public_bucket=False))
        printed = capsys.readouterr().out
        assert not (out / "priv-setup-bucket.yaml").exists()
        assert not (out / "armada-priv-setup-bucket.yaml").exists()
        assert "priv-setup-bucket.yaml" not in printed
        configmap = yaml.safe_load((out / "configmap.yaml").read_text())
        assert not any("setup-bucket" in k for k in configmap["data"])
        # The orchestrator skips the step when the ConfigMap lacks it.
        # Read the script from the parsed YAML: the raw file folds long lines
        # wherever PyYAML chooses.
        workflow = yaml.safe_load((out / "workflow.yaml").read_text())
        script = workflow["spec"]["template"]["spec"]["containers"][0]["args"][0]
        assert "if [ -f /yamls/priv-setup-bucket.yaml ]" in script

    @pytest.mark.timeout(60)
    def test_raster_private_bucket(self, tmp_path, monkeypatch):
        import cng_datasets.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
        from cng_datasets.k8s.workflows import generate_raster_workflow
        generate_raster_workflow(dataset_name="rpriv", source_urls="https://example.com/x.tif",
                                 bucket="b", output_dir=str(tmp_path / "out"),
                                 profile=_profile(tmp_path, public_bucket="false"))
        out = tmp_path / "out"
        assert not (out / "rpriv-setup-bucket.yaml").exists()
        workflow = yaml.safe_load((out / "workflow.yaml").read_text())
        assert "if [ -f /yamls/rpriv-setup-bucket.yaml ]" in workflow["spec"]["template"]["spec"]["containers"][0]["args"][0]


class TestNodeSelector:
    @pytest.mark.timeout(10)
    def test_profile_node_selector_on_every_pod(self, tmp_path):
        out = tmp_path / "out"
        generate_dataset_workflow(
            dataset_name="sel", source_url=FIXTURE_URL, bucket="b", output_dir=str(out),
            profile=_profile(tmp_path, node_affinity="none",
                             node_selector={"kubernetes.io/arch": "amd64"}))
        jobs = list(_jobs(out))
        assert jobs
        for name, job in jobs:
            spec = job["spec"]["template"]["spec"]
            assert spec["nodeSelector"] == {"kubernetes.io/arch": "amd64"}, name
            assert "affinity" not in spec, name

    @pytest.mark.timeout(10)
    def test_survives_armada_conversion(self, tmp_path):
        out = tmp_path / "out"
        generate_dataset_workflow(
            dataset_name="sel", source_url=FIXTURE_URL, bucket="b", output_dir=str(out),
            backend="armada",
            profile=_profile(tmp_path, node_selector={"kubernetes.io/arch": "amd64"}))
        armada = yaml.safe_load((out / "armada-sel-convert.yaml").read_text())
        assert armada["jobs"][0]["podSpec"]["nodeSelector"] == {"kubernetes.io/arch": "amd64"}

    @pytest.mark.timeout(10)
    def test_default_has_no_node_selector(self, tmp_path):
        generate_dataset_workflow(dataset_name="sel", source_url=FIXTURE_URL,
                                  bucket="b", output_dir=str(tmp_path))
        for name, job in _jobs(tmp_path):
            assert "nodeSelector" not in job["spec"]["template"]["spec"], name


class TestConvertStorage:
    @pytest.mark.timeout(10)
    def test_flag_sets_convert_ephemeral_storage(self, tmp_path):
        generate_dataset_workflow(dataset_name="cs", source_url=FIXTURE_URL, bucket="b",
                                  output_dir=str(tmp_path), convert_storage="80Gi")
        job = yaml.safe_load((tmp_path / "cs-convert.yaml").read_text())
        res = job["spec"]["template"]["spec"]["containers"][0]["resources"]
        assert res["requests"]["ephemeral-storage"] == "80Gi"
        assert res["limits"]["ephemeral-storage"] == "80Gi"
