"""Armada hex jobs sized by the plan, and written in batches (#373).

On Armada a planned vector build used to inherit k8s's 200-completion cap,
packing a large source into 200 fat chunks, and wrote one pod spec per index
into a single file (21 MB for 13,000 jobs). Now the plan decides the chunk
count, `armada-hex` writes the hex jobs once the plan exists, and large steps
are split into batch files.
"""

import functools
import json
import sys
from pathlib import Path

import duckdb
import pytest
import yaml

import cng_datasets.k8s.armada as armada
import cng_datasets.k8s.workflows as wf
from cng_datasets.k8s import generate_dataset_workflow
from cng_datasets.k8s.armada import armada_hex_from_plan, write_indexed_batches

FIXTURE_URL = "https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg"


def _indexed_job(completions=2000):
    return {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": "x-hex", "namespace": "ns"},
        "spec": {
            "completions": completions, "completionMode": "Indexed",
            "template": {"spec": {"restartPolicy": "Never", "containers": [{
                "name": "w", "image": "img",
                "command": ["bash", "-c", "work --chunk ${JOB_COMPLETION_INDEX}"],
            }]}},
        },
    }


def _load(path):
    loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
    return yaml.load(Path(path).read_text(), Loader=loader)


class TestBatchFiles:
    def test_splits_into_numbered_batches_in_one_job_set(self, tmp_path):
        files = write_indexed_batches(_indexed_job(), tmp_path / "armada-x-hex", queue="q",
                                      job_set_id="x-hex", indices=list(range(23)),
                                      batch_size=10)
        assert [Path(f).name for f in files] == [
            "armada-x-hex-0000.yaml", "armada-x-hex-0001.yaml", "armada-x-hex-0002.yaml"]
        specs = [_load(f) for f in files]
        assert [len(s["jobs"]) for s in specs] == [10, 10, 3]
        assert {s["jobSetId"] for s in specs} == {"x-hex"}
        last = specs[-1]["jobs"][-1]["podSpec"]["containers"][0]["command"][-1]
        assert last == "work --chunk 22"

    def test_small_step_keeps_one_file_and_clears_stale_batches(self, tmp_path):
        write_indexed_batches(_indexed_job(), tmp_path / "armada-x-hex", queue="q",
                              job_set_id="x-hex", indices=list(range(23)), batch_size=10)
        (tmp_path / "armada-x-hex-parts.yaml").write_text("another step")
        files = write_indexed_batches(_indexed_job(), tmp_path / "armada-x-hex", queue="q",
                                      job_set_id="x-hex", indices=list(range(4)),
                                      batch_size=10)
        assert [Path(f).name for f in files] == ["armada-x-hex.yaml"]
        assert sorted(p.name for p in tmp_path.glob("armada-x-hex*.yaml")) == [
            "armada-x-hex-parts.yaml", "armada-x-hex.yaml"]

    def test_retry_warning_printed_once(self, tmp_path, capsys):
        job = _indexed_job()
        job["spec"]["backoffLimitPerIndex"] = 2
        write_indexed_batches(job, tmp_path / "armada-x-hex", queue="q", job_set_id="x-hex",
                              indices=list(range(25)), batch_size=10)
        assert capsys.readouterr().out.count("Dropping k8s Job-level retry") == 1


class TestVectorOnArmada:
    @pytest.mark.timeout(30)
    def test_fixed_chunks_are_batched(self, tmp_path, monkeypatch):
        # Batches of 5 stand in for the default 500, to keep the test fast.
        monkeypatch.setattr(wf, "convert_workflow_to_armada", functools.partial(
            armada.convert_workflow_to_armada, batch_size=5))
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 12)
        generate_dataset_workflow(dataset_name="big", source_url=FIXTURE_URL, bucket="b",
                                  output_dir=str(tmp_path), h3_resolution=10,
                                  chunk_size=1, backend="armada")
        batches = sorted(p.name for p in tmp_path.glob("armada-big-hex-*.yaml"))
        assert batches == ["armada-big-hex-0000.yaml", "armada-big-hex-0001.yaml",
                           "armada-big-hex-0002.yaml"]
        assert not (tmp_path / "armada-big-hex.yaml").exists()

    @pytest.mark.timeout(30)
    def test_planned_build_defers_hex_to_the_plan(self, tmp_path, monkeypatch, capsys):
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 12_868_224)
        generate_dataset_workflow(dataset_name="regrid", source_url=FIXTURE_URL, bucket="b",
                                  output_dir=str(tmp_path), h3_resolution=11,
                                  backend="armada")
        printed = capsys.readouterr().out
        assert not list(tmp_path.glob("armada-regrid-hex*.yaml"))
        spec = json.loads((tmp_path / "armada-regrid-hex.json").read_text())
        assert spec["plan_url"] == "s3://b/regrid/_hex_plan.parquet"
        assert spec["k8s_yaml"] == "regrid-hex.yaml"
        # No 200 cap: the plan is bounded only by the row count.
        hex_job = _load(tmp_path / "regrid-hex.yaml")
        assert hex_job["spec"]["completions"] == 12_868_224
        plan_cmd = _load(tmp_path / "regrid-plan.yaml")["spec"]["template"]["spec"][
            "containers"][0]["command"][-1]
        assert "--max-chunks 12868224" in plan_cmd
        assert f"cng-datasets armada-hex {tmp_path}/armada-regrid-hex.json" in printed
        # The deferred step sits between plan and repartition in the run order.
        order = printed[printed.index("To run"):]
        assert order.index("armada-regrid-plan.yaml") < order.index("armada-hex") \
            < order.index("armada-regrid-repartition.yaml")

    @pytest.mark.timeout(30)
    def test_k8s_keeps_the_200_cap(self, tmp_path, monkeypatch):
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 1_000_000)
        generate_dataset_workflow(dataset_name="k8s-ds", source_url=FIXTURE_URL, bucket="b",
                                  output_dir=str(tmp_path), h3_resolution=10)
        assert _load(tmp_path / "k8s-ds-hex.yaml")["spec"]["completions"] == 200


class TestArmadaHexFromPlan:
    @pytest.fixture
    def spec(self, tmp_path, monkeypatch):
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        generate_dataset_workflow(dataset_name="plan-ds", source_url=FIXTURE_URL, bucket="b",
                                  output_dir=str(tmp_path), h3_resolution=10,
                                  backend="armada")
        return tmp_path / "armada-plan-ds-hex.json"

    def test_writes_exactly_the_planned_chunks(self, spec):
        files = armada_hex_from_plan(str(spec), chunks=12, batch_size=5)
        specs = [_load(f) for f in files]
        assert [len(s["jobs"]) for s in specs] == [5, 5, 2]
        assert {s["queue"] for s in specs} == {"geo-workflows"}

    def test_reads_the_plan_when_no_count_is_given(self, spec, monkeypatch):
        seen = {}

        def fake_count(url, endpoint, https=True):
            seen.update(url=url, endpoint=endpoint)
            return 7

        monkeypatch.setattr(armada, "_plan_chunk_count", fake_count)
        files = armada_hex_from_plan(str(spec))
        assert [len(_load(f)["jobs"]) for f in files] == [7]
        assert seen == {"url": "s3://b/plan-ds/_hex_plan.parquet",
                        "endpoint": "s3-west.nrp-nautilus.io"}

    def test_refuses_more_chunks_than_the_bound(self, spec):
        with pytest.raises(ValueError, match="past the hex Job"):
            armada_hex_from_plan(str(spec), chunks=5001)

    def test_cli(self, spec, monkeypatch, capsys):
        from cng_datasets import cli
        monkeypatch.setattr(sys, "argv", ["cng-datasets", "armada-hex", str(spec),
                                          "--chunks", "3"])
        cli.main()
        assert "armadactl submit" in capsys.readouterr().out
        assert len(_load(spec.parent / "armada-plan-ds-hex.yaml")["jobs"]) == 3


def test_plan_chunk_count_reads_a_parquet(tmp_path, monkeypatch):
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    plan = tmp_path / "plan.parquet"
    duckdb.sql(f"COPY (SELECT range AS chunk_id FROM range(9)) TO '{plan}'")
    assert armada._plan_chunk_count(str(plan), "s3.example.org") == 9


@pytest.mark.timeout(60)
def test_raster_submit_order_lists_only_existing_files(tmp_path, monkeypatch, capsys):
    import cng_datasets.raster.cog as cog
    monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
    profile = tmp_path / "p.yaml"
    profile.write_text("public_bucket: false\n")
    wf.generate_raster_workflow(dataset_name="ras-ds", source_urls="https://example.com/x.tif",
                                bucket="b", output_dir=str(tmp_path / "out"),
                                backend="armada", profile=str(profile))
    order = capsys.readouterr().out.split("To run")[-1]
    assert "setup-bucket" not in order
    assert "armada-ras-ds-hex.yaml" in order
