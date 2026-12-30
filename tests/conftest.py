"""Shared pytest fixtures.

The main job here is to keep workflow-generation tests off the network.
``generate_dataset_workflow`` introspects the source file by shelling out to
``ogrinfo`` (via ``_count_source_features`` and ``_detect_geometry_type``).
Most tests pass a remote fixture URL, so those calls reach across the network;
when the NRP endpoint is slow they hang past the 10 s pytest timeout and flake
CI (PRs #109–#111 each burned reruns on exactly this). Stub both with
deterministic defaults so generation logic is exercised without any I/O.
"""

import os

import pytest


def _tippecanoe_threads() -> str:
    """A power of 2 no larger than the pod's CPU quota, capped at 128: what the
    generated PMTiles jobs export (#77, #273). Left unset, tippecanoe sizes
    itself from the node's cores, and on a 256-core node its shard count is
    not a power of 2 and it aborts, which failed a test on one NRP node (#421)."""
    try:
        from cng_datasets.raster.cog import _cgroup_cpu_count
        n = _cgroup_cpu_count() or 4
    except Exception:
        n = 4
    n = max(1, min(int(n), 128))
    return str(1 << (n.bit_length() - 1))


# Tests that run tippecanoe inherit this, as the generated jobs' pods do.
os.environ.setdefault("TIPPECANOE_MAX_THREADS", _tippecanoe_threads())


@pytest.fixture(autouse=True)
def stub_source_introspection(request, monkeypatch):
    """Replace the network-touching source-introspection helpers with stubs.

    Tests that need a specific feature count already re-patch
    ``_count_source_features`` in their own body, and that override wins
    (it runs after this fixture). No test exercises the real detectors, so
    deterministic defaults are safe; a test can still opt back into the real
    implementations with ``@pytest.mark.realnetwork``.
    """
    if request.node.get_closest_marker("realnetwork"):
        return
    try:
        import cng_datasets.k8s.workflows as wf
    except Exception:
        return
    # 5 matches the canonical test fixture (test-fixture.gpkg, 5 features), so
    # the chunking-math tests that count it get the same answer offline. Tests
    # needing a different count re-patch in their own body (that override wins).
    monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5, raising=False)
    monkeypatch.setattr(wf, "_detect_geometry_type", lambda *a, **k: "polygon", raising=False)
