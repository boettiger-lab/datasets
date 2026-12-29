"""Several hex chunks per Armada job (#393).

One Armada job per sub-h0 chunk put ~29k jobs of about 75 seconds each on
NRP's queue, and their pods' etcd writes overloaded its control plane. NRP now
rate-limits Armada to 1 pod/s per queue and asks for jobs of 10+ minutes. A
bundled job runs K consecutive chunks in turn, each in its own shell.
"""

import os
import subprocess
from pathlib import Path

import pytest
import yaml

import cng_datasets.k8s.workflows as wf
from cng_datasets.k8s import generate_dataset_workflow
from cng_datasets.k8s.armada import (
    CHUNKS_PER_JOB_ANNOTATION,
    armada_hex_from_plan,
    bundle_indices,
    k8s_indexed_job_to_armada,
    write_indexed_batches,
)
from cng_datasets.k8s.workflows import generate_raster_workflow

FIXTURE_URL = "https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg"


def _job(completions=7, script="echo chunk ${JOB_COMPLETION_INDEX}", annotations=None,
         command=None):
    metadata = {"name": "x-hex", "namespace": "ns"}
    if annotations:
        metadata["annotations"] = annotations
    return {
        "apiVersion": "batch/v1", "kind": "Job", "metadata": metadata,
        "spec": {
            "completions": completions, "completionMode": "Indexed",
            "template": {"spec": {"restartPolicy": "Never", "containers": [{
                "name": "hex-task", "image": "img",
                "command": command or ["bash", "-c", script],
                "env": [{"name": "KEEP", "value": "1"}],
            }]}},
        },
    }


def _container(job):
    return job["podSpec"]["containers"][0]


def _run_bundle(container, tmp_path):
    """Run a bundled container's command locally, as its pod would."""
    env = {**os.environ, **{e["name"]: e["value"] for e in container["env"]}}
    return subprocess.run(container["command"], env=env, cwd=tmp_path,
                          capture_output=True, text=True, timeout=30)


class TestBundling:
    def test_bundle_indices(self):
        assert bundle_indices([0, 1, 2, 3, 4, 5, 6], 3) == [[0, 1, 2], [3, 4, 5], [6]]
        assert bundle_indices([3, 11], 8) == [[3, 11]]
        with pytest.raises(ValueError):
            bundle_indices([1], 0)

    def test_one_chunk_per_job_is_unchanged(self):
        spec = k8s_indexed_job_to_armada(_job(), queue="q", job_set_id="s", chunks_per_job=1)
        assert len(spec["jobs"]) == 7
        assert _container(spec["jobs"][3])["command"] == ["bash", "-c", "echo chunk 3"]
        assert "CNG_UNIT_SCRIPT" not in str(spec)

    def test_jobs_run_consecutive_chunks(self):
        spec = k8s_indexed_job_to_armada(_job(), queue="q", job_set_id="s", chunks_per_job=3)
        assert len(spec["jobs"]) == 3
        loops = [_container(j)["command"][2] for j in spec["jobs"][:2]]
        assert "for i in 0 1 2; do" in loops[0]
        assert "for i in 3 4 5; do" in loops[1]
        # A bundle of one is the plain single-chunk job.
        assert _container(spec["jobs"][2])["command"] == ["bash", "-c", "echo chunk 6"]
        # The unit script keeps its placeholder; the loop supplies the index.
        env = {e["name"]: e["value"] for e in _container(spec["jobs"][0])["env"]}
        assert env["CNG_UNIT_SCRIPT"] == "echo chunk ${JOB_COMPLETION_INDEX}"
        assert env["KEEP"] == "1"

    def test_the_annotation_sets_it(self):
        job = _job(annotations={CHUNKS_PER_JOB_ANNOTATION: "4"})
        assert len(k8s_indexed_job_to_armada(job, queue="q", job_set_id="s")["jobs"]) == 2
        # An explicit value wins over the annotation.
        assert len(k8s_indexed_job_to_armada(job, queue="q", job_set_id="s",
                                             chunks_per_job=1)["jobs"]) == 7

    def test_a_failed_chunk_does_not_stop_the_rest(self, tmp_path):
        script = ('set -e\n'
                  'if [ "${JOB_COMPLETION_INDEX}" = 1 ]; then false; fi\n'
                  'touch done-${JOB_COMPLETION_INDEX}\n')
        spec = k8s_indexed_job_to_armada(_job(completions=3, script=script), queue="q",
                                         job_set_id="s", chunks_per_job=3)
        result = _run_bundle(_container(spec["jobs"][0]), tmp_path)
        assert result.returncode == 1
        assert sorted(p.name for p in tmp_path.iterdir()) == ["done-0", "done-2"]
        assert "Chunks that failed in this job: 1" in result.stderr

    def test_all_chunks_passing_exits_zero(self, tmp_path):
        spec = k8s_indexed_job_to_armada(
            _job(completions=2, script="set -e\ntouch done-${JOB_COMPLETION_INDEX}\nexit 0"),
            queue="q", job_set_id="s", chunks_per_job=2)
        result = _run_bundle(_container(spec["jobs"][0]), tmp_path)
        assert result.returncode == 0, result.stderr
        assert sorted(p.name for p in tmp_path.iterdir()) == ["done-0", "done-1"]

    def test_a_container_that_is_not_a_shell_script_is_refused(self):
        job = _job(command=["cng-datasets", "raster", "--chunk-index", "${JOB_COMPLETION_INDEX}"])
        with pytest.raises(ValueError, match="--chunks-per-job 1"):
            k8s_indexed_job_to_armada(job, queue="q", job_set_id="s", chunks_per_job=2)

    def test_batch_files_hold_whole_jobs(self, tmp_path):
        files = write_indexed_batches(_job(completions=10), tmp_path / "armada-x-hex",
                                      queue="q", job_set_id="s", indices=list(range(10)),
                                      batch_size=2, chunks_per_job=3)
        jobs = [yaml.safe_load(Path(f).read_text())["jobs"] for f in files]
        assert [len(j) for j in jobs] == [2, 2]
        assert "for i in 6 7 8; do" in _container(jobs[1][0])["command"][2]


class TestRasterDefaults:
    @staticmethod
    def _build(tmpdir, monkeypatch, **kwargs):
        import cng_datasets.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
        kwargs.setdefault("chunk_resolution", 1)
        generate_raster_workflow(dataset_name="ras", source_urls="https://e.com/x.tif",
                                 bucket="b", output_dir=str(tmpdir), h0_subset=[50],
                                 backend="armada", **kwargs)
        hex_job = yaml.safe_load((Path(tmpdir) / "ras-hex.yaml").read_text())
        armada_jobs = []
        for f in sorted(Path(tmpdir).glob("armada-ras-hex*.yaml")):
            armada_jobs += yaml.safe_load(f.read_text())["jobs"]
        return hex_job, armada_jobs

    @pytest.mark.timeout(20)
    @pytest.mark.parametrize("profile", [None, "nrp"])
    def test_chunked_hex_runs_eight_per_job_on_nrp(self, tmp_path, monkeypatch, capsys, profile):
        hex_job, jobs = self._build(tmp_path, monkeypatch, profile=profile)
        assert hex_job["spec"]["completions"] <= 8   # one h0 cell's res-1 children
        assert hex_job["metadata"]["annotations"][CHUNKS_PER_JOB_ANNOTATION] == "8"
        assert len(jobs) == 1
        assert "Hex chunks per Armada job: 8" in capsys.readouterr().out

    @pytest.mark.timeout(20)
    def test_h0_level_hex_stays_one_per_job(self, tmp_path, monkeypatch):
        hex_job, jobs = self._build(tmp_path, monkeypatch, chunk_resolution=0)
        assert "annotations" not in hex_job["metadata"]
        assert len(jobs) == hex_job["spec"]["completions"]

    @pytest.mark.timeout(20)
    def test_the_flag_wins(self, tmp_path, monkeypatch):
        hex_job, jobs = self._build(tmp_path, monkeypatch, chunks_per_job=1)
        n = hex_job["spec"]["completions"]
        assert len(jobs) == n > 3
        hex_job, jobs = self._build(tmp_path, monkeypatch, chunks_per_job=3)
        assert len(jobs) == -(-n // 3)

    @pytest.mark.timeout(20)
    def test_another_profile_does_not_inherit_nrps_bundling(self, tmp_path, monkeypatch):
        profile = tmp_path / "other.yaml"
        profile.write_text(yaml.safe_dump({"name": "other", "node_affinity": "none"}))
        out = tmp_path / "out"
        hex_job, jobs = self._build(out, monkeypatch, profile=str(profile))
        assert len(jobs) == hex_job["spec"]["completions"]

    @pytest.mark.timeout(20)
    def test_k8s_backend_is_unchanged(self, tmp_path, monkeypatch):
        import cng_datasets.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
        generate_raster_workflow(dataset_name="ras", source_urls="https://e.com/x.tif",
                                 bucket="b", output_dir=str(tmp_path), h0_subset=[50],
                                 chunk_resolution=1)
        hex_job = yaml.safe_load((tmp_path / "ras-hex.yaml").read_text())
        assert "annotations" not in hex_job["metadata"]


class TestVectorAndGapfill:
    @pytest.mark.timeout(30)
    def test_vector_bundles_only_when_asked(self, tmp_path, monkeypatch):
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        generate_dataset_workflow(dataset_name="vec", source_url=FIXTURE_URL, bucket="b",
                                  output_dir=str(tmp_path / "plain"), h3_resolution=10,
                                  backend="armada")
        spec = tmp_path / "plain" / "armada-vec-hex.json"
        assert len(yaml.safe_load(Path(armada_hex_from_plan(str(spec), chunks=10)[0])
                                  .read_text())["jobs"]) == 10

        generate_dataset_workflow(dataset_name="vec", source_url=FIXTURE_URL, bucket="b",
                                  output_dir=str(tmp_path / "k4"), h3_resolution=10,
                                  backend="armada", chunks_per_job=4)
        spec = tmp_path / "k4" / "armada-vec-hex.json"
        files = armada_hex_from_plan(str(spec), chunks=10)
        assert len(yaml.safe_load(Path(files[0]).read_text())["jobs"]) == 3
        files = armada_hex_from_plan(str(spec), chunks=10, chunks_per_job=1)
        assert len(yaml.safe_load(Path(files[0]).read_text())["jobs"]) == 10

    @pytest.mark.timeout(30)
    def test_gapfill_bundles_as_the_manifest_says(self, tmp_path, monkeypatch):
        import cng_datasets.raster.merge as merge
        monkeypatch.setattr(merge, "find_missing_chunks", lambda *a: [3, 4, 9, 11, 12])
        manifest = tmp_path / "hex.yaml"
        manifest.write_text(yaml.safe_dump(
            _job(completions=20, annotations={CHUNKS_PER_JOB_ANNOTATION: "2"})))
        out = tmp_path / "gapfill.yaml"
        assert merge.generate_gapfill("s3://b/c", 20, str(manifest), str(out)) == [3, 4, 9, 11, 12]
        jobs = yaml.safe_load(out.read_text())["jobs"]
        assert len(jobs) == 3
        assert "for i in 3 4; do" in _container(jobs[0])["command"][2]

        merge.generate_gapfill("s3://b/c", 20, str(manifest), str(out), chunks_per_job=1)
        assert len(yaml.safe_load(out.read_text())["jobs"]) == 5
