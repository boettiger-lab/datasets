"""The names from before the package was renamed to hexbuild (#427)."""

import shutil
import subprocess
import sys

import pytest

import hexbuild

pytest.importorskip("cng_datasets", reason="the compat package is not installed")


def run(*args):
    return subprocess.run(args, capture_output=True, text=True, timeout=60)


def python(code):
    r = run(sys.executable, "-c", code)
    assert r.returncode == 0, r.stderr
    return r.stdout.strip()


def test_version():
    assert python("import cng_datasets; print(cng_datasets.__version__)") == hexbuild.__version__


@pytest.mark.timeout(90)
@pytest.mark.parametrize("first, second", [("cng_datasets", "hexbuild"), ("hexbuild", "cng_datasets")])
def test_same_module_under_both_names(first, second):
    python(f"""
import importlib, pickle
for m in ("storage", "storage.s3", "k8s.workflows", "k8s.armada", "raster.cog",
          "vector.convert_to_parquet", "provenance"):
    a = importlib.import_module("{first}." + m)
    b = importlib.import_module("{second}." + m)
    assert a is b, m
    assert a.__name__ == a.__spec__.name == "hexbuild." + m, (a.__name__, a.__spec__)
import cng_datasets.raster.cog
from cng_datasets.k8s import workflows
from cng_datasets.raster.cog import _cgroup_cpu_count
assert cng_datasets.raster.cog is importlib.import_module("hexbuild.raster.cog")
assert pickle.loads(pickle.dumps(_cgroup_cpu_count)) is _cgroup_cpu_count
""")


def test_patching_the_old_name_reaches_the_new_one():
    python("""
from unittest.mock import patch
import hexbuild.k8s.workflows as wf
with patch("cng_datasets.k8s.workflows._count_source_features", return_value=7):
    assert wf._count_source_features("x") == 7
""")


def test_a_missing_module_is_reported_by_the_name_used():
    out = python("""
try:
    import cng_datasets.nothing_here
except ModuleNotFoundError as e:
    print(e.name)
""")
    assert out == "cng_datasets.nothing_here"


@pytest.mark.timeout(90)
@pytest.mark.parametrize("old, new", [
    ("cng-datasets", "hexbuild"),
    ("cng-convert-to-parquet", "hexbuild-convert-to-parquet"),
])
def test_commands(old, new):
    assert shutil.which(old) and shutil.which(new)
    a, b = run(old, "--help"), run(new, "--help")
    assert a.returncode == b.returncode == 0, a.stderr + b.stderr
    assert "usage: " + old in a.stdout and "usage: " + new in b.stdout


@pytest.mark.timeout(60)
def test_python_dash_m():
    r = run(sys.executable, "-m", "cng_datasets.cli", "--help")
    assert r.returncode == 0, r.stderr
    assert "workflow" in r.stdout


def test_profiles_in_the_old_directory_are_still_found(tmp_path, monkeypatch):
    import hexbuild.k8s.workflows as wf
    old, new = tmp_path / "old", tmp_path / "new"
    old.mkdir(), new.mkdir()
    monkeypatch.setattr(wf, "_LEGACY_USER_PROFILES_DIR", old)
    monkeypatch.setattr(wf, "_USER_PROFILES_DIR", new)
    (old / "mine.yaml").write_text("namespace: from-old\n")
    assert wf.load_profile("mine")["namespace"] == "from-old"
    (new / "mine.yaml").write_text("namespace: from-new\n")
    assert wf.load_profile("mine")["namespace"] == "from-new"


def test_names_other_things_depend_on_are_unchanged():
    """Clusters hold this service account, and published files this key."""
    from hexbuild.k8s import armada, workflows
    from hexbuild.provenance import build_metadata
    import inspect
    assert "cng_datasets_version" in build_metadata()
    assert '"serviceAccountName": "cng-datasets-workflow"' in inspect.getsource(workflows)
    assert armada.CHUNKS_PER_JOB_ANNOTATION == "cng-datasets/armada-chunks-per-job"
