"""Vector hex pods sized on their own (#373, items 12 and 13).

The vector hex CPU was fixed at 4 with no flag, and DuckDB in the pod ran a
thread per host core. --hex-memory also sized the plan and PMTiles pods, so
right-sizing hex starved tippecanoe.
"""

import pytest
import yaml

import cng_datasets.k8s.workflows as wf
from cng_datasets.k8s import generate_dataset_workflow

FIXTURE_URL = "https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg"


def _container(path):
    return yaml.safe_load(path.read_text())["spec"]["template"]["spec"]["containers"][0]


def _env(c):
    return {e["name"]: e.get("value") for e in c["env"]}


@pytest.fixture(autouse=True)
def _count(monkeypatch):
    monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)


@pytest.mark.timeout(10)
def test_plan_and_pmtiles_do_not_inherit_hex_memory(tmp_path):
    generate_dataset_workflow(dataset_name="hex-ds", source_url=FIXTURE_URL, bucket="b",
                              output_dir=str(tmp_path), h3_resolution=10, hex_memory="12Gi")
    hexc = _container(tmp_path / "hex-ds-hex.yaml")
    assert hexc["resources"]["requests"]["cpu"] == "4"
    assert _env(hexc)["CNG_POD_CPU"] == "4"
    assert hexc["resources"]["requests"]["memory"] == "12Gi"
    for step in ("plan", "pmtiles"):
        assert _container(tmp_path / f"hex-ds-{step}.yaml")["resources"]["requests"]["memory"] == "8Gi"


@pytest.mark.timeout(10)
def test_hex_cpu_and_memory_leave_plan_and_pmtiles_alone(tmp_path):
    generate_dataset_workflow(dataset_name="hex-ds", source_url=FIXTURE_URL, bucket="b",
                              output_dir=str(tmp_path), h3_resolution=10,
                              hex_cpu=1, hex_memory="2Gi",
                              plan_memory="4Gi", pmtiles_memory="16Gi")
    hexc = _container(tmp_path / "hex-ds-hex.yaml")
    assert hexc["resources"]["requests"] == {"cpu": "1", "memory": "2Gi",
                                             "ephemeral-storage": "10Gi"}
    assert hexc["resources"]["limits"]["cpu"] == "1"
    assert _env(hexc)["CNG_POD_CPU"] == "1"
    assert _container(tmp_path / "hex-ds-plan.yaml")["resources"]["requests"]["memory"] == "4Gi"
    assert _container(tmp_path / "hex-ds-pmtiles.yaml")["resources"]["requests"]["memory"] == "16Gi"


@pytest.mark.timeout(10)
def test_chunked_pmtiles_take_pmtiles_memory(tmp_path):
    generate_dataset_workflow(dataset_name="hex-ds", source_url=FIXTURE_URL, bucket="b",
                              output_dir=str(tmp_path), h3_resolution=10,
                              hex_memory="2Gi", pmtiles_memory="16Gi", pmtiles_chunks=4)
    for step in ("pmtiles-parts", "pmtiles-overview", "pmtiles-merge"):
        c = _container(tmp_path / f"hex-ds-{step}.yaml")
        assert c["resources"]["requests"]["memory"] == "16Gi", step
    overview = _env(_container(tmp_path / "hex-ds-pmtiles-overview.yaml"))
    assert overview["DUCKDB_MEMORY_LIMIT"] == wf._duckdb_memory_limit("16Gi")


@pytest.mark.parametrize("bad", ["0", "-1", "lots"])
def test_bad_hex_cpu_is_refused(tmp_path, bad):
    with pytest.raises(ValueError, match="hex_cpu"):
        generate_dataset_workflow(dataset_name="hex-ds", source_url=FIXTURE_URL, bucket="b",
                                  output_dir=str(tmp_path), h3_resolution=10, hex_cpu=bad)


@pytest.mark.timeout(10)
def test_cli_flags_reach_the_manifests(tmp_path, monkeypatch):
    import sys
    from cng_datasets import cli
    out = tmp_path / "out"
    monkeypatch.setattr(sys, "argv", [
        "cng-datasets", "workflow", "--dataset", "hex-ds", "--source-url", FIXTURE_URL,
        "--bucket", "b", "--h3-resolution", "10", "--hex-cpu", "1", "--hex-memory", "2Gi",
        "--plan-memory", "3Gi", "--pmtiles-memory", "16Gi", "--output-dir", str(out)])
    cli.main()
    assert _container(out / "hex-ds-hex.yaml")["resources"]["requests"]["cpu"] == "1"
    assert _container(out / "hex-ds-plan.yaml")["resources"]["requests"]["memory"] == "3Gi"
    assert _container(out / "hex-ds-pmtiles.yaml")["resources"]["requests"]["memory"] == "16Gi"


@pytest.mark.timeout(60)
@pytest.mark.parametrize("request_, threads", [("1", 1), ("2", 2), ("1500m", 2)])
def test_duckdb_threads_follow_the_cpu_request(monkeypatch, request_, threads):
    from cng_datasets.vector.h3_tiling import setup_duckdb_connection
    monkeypatch.setenv("CNG_POD_CPU", request_)
    con = setup_duckdb_connection()
    assert con.execute("SELECT current_setting('threads')").fetchone()[0] == threads
