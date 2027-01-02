"""
Unit tests for K8s workflow generation.
"""

import tempfile
import yaml
from pathlib import Path
import pytest

from hexbuild.k8s import generate_dataset_workflow, K8sJobManager, load_profile, cluster_config_from_args, ClusterConfig
from hexbuild.k8s.workflows import generate_raster_workflow


class TestK8sJobManager:
    """Test Kubernetes job manager functionality."""
    
    @pytest.mark.timeout(5)
    def test_basic_job_generation(self):
        """Test generating a basic Kubernetes job."""
        manager = K8sJobManager(namespace="test-ns")
        
        job_spec = manager.generate_job_yaml(
            job_name="test-job",
            command=["python", "-c"],
            args=["print('hello')"],
            cpu="1",
            memory="2Gi"
        )
        
        assert job_spec["metadata"]["name"] == "test-job"
        assert job_spec["metadata"]["namespace"] == "test-ns"
        assert job_spec["spec"]["template"]["spec"]["containers"][0]["command"] == ["python", "-c"]
        assert job_spec["spec"]["template"]["spec"]["containers"][0]["args"] == ["print('hello')"]
        
    @pytest.mark.timeout(5)
    def test_chunked_job_generation(self):
        """Test generating an indexed/chunked job."""
        manager = K8sJobManager(namespace="test-ns")
        
        job_spec = manager.generate_chunked_job(
            job_name="chunked-job",
            script_path="/app/process.py",
            num_chunks=10,
            base_args=["--input", "data.parquet"],
            cpu="2",
            memory="4Gi",
            parallelism=5
        )
        
        assert job_spec["metadata"]["name"] == "chunked-job"
        assert job_spec["spec"]["completions"] == 10
        assert job_spec["spec"]["parallelism"] == 5
        assert job_spec["spec"]["completionMode"] == "Indexed"
        
    @pytest.mark.timeout(5)
    def test_job_yaml_save(self):
        """Test saving job spec to YAML file."""
        manager = K8sJobManager()
        
        job_spec = manager.generate_job_yaml(
            job_name="save-test",
            command=["echo", "test"]
        )
        
        with tempfile.TemporaryDirectory() as tmpdir:
            output_path = Path(tmpdir) / "test-job.yaml"
            manager.save_job_yaml(job_spec, str(output_path))
            
            assert output_path.exists()
            
            # Verify YAML is valid
            with open(output_path) as f:
                loaded = yaml.safe_load(f)
                assert loaded["metadata"]["name"] == "save-test"


class TestWorkflowGeneration:
    """Test complete workflow generation."""
    
    @pytest.mark.timeout(5)
    def test_generate_complete_workflow(self):
        """Test generating all workflow files."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-dataset",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                namespace="test-ns"
            )
            
            output_path = Path(tmpdir)
            
            # Check all expected files exist
            expected_files = [
                "test-dataset-convert.yaml",
                "test-dataset-pmtiles.yaml",
                "test-dataset-hex.yaml",
                "test-dataset-repartition.yaml",
                "workflow-rbac.yaml",
                "workflow.yaml"
            ]
            
            for filename in expected_files:
                filepath = output_path / filename
                assert filepath.exists(), f"Missing file: {filename}"
                
                # Verify YAML is valid
                with open(filepath) as f:
                    loaded = yaml.safe_load_all(f)
                    specs = list(loaded)
                    assert len(specs) > 0, f"Empty YAML file: {filename}"
    
    @pytest.mark.timeout(5)
    def test_convert_job_content(self):
        """Test convert job has correct content."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir
            )
            
            convert_file = Path(tmpdir) / "test-ds-convert.yaml"
            with open(convert_file) as f:
                job = yaml.safe_load(f)
                
            assert job["metadata"]["name"] == "test-ds-convert"
            
            # Check that the command uses bash
            command = job["spec"]["template"]["spec"]["containers"][0]["command"]
            assert "bash" in command or "sh" in command
            
            # Check that S3 bucket is referenced in args or command
            container_spec = job["spec"]["template"]["spec"]["containers"][0]
            all_text = str(container_spec)
            assert "test-bucket" in all_text
    
    @pytest.mark.timeout(5)
    def test_convert_command_quotes_source_url(self):
        """Source URLs with '&' query strings must be quoted so bash -c does
        not split the command on job-control operators. Regression for #147."""
        from hexbuild.k8s.workflows import _generate_convert_job

        url = "https://example.com/data?format=shp&a=1&b=2"
        with tempfile.TemporaryDirectory() as tmpdir:
            manager = K8sJobManager(namespace="biodiversity")
            _generate_convert_job(
                manager, "mre-test", url, "public-test",
                Path(tmpdir), "https://github.com/x/y",
            )
            job = yaml.safe_load((Path(tmpdir) / "mre-test-convert.yaml").read_text())

        convert_cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][-1]
        # The URL is passed as a single quoted argument (shlex.quote uses '...').
        assert f"'{url}'" in convert_cmd
        # And never appears bare, where bash would background on the first '&'.
        assert f"\n  {url}" not in convert_cmd

    @pytest.mark.timeout(5)
    def test_hex_job_chunked(self):
        """Test hex job uses automatic chunking (defaults when bucket doesn't exist)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir
            )
            
            hex_file = Path(tmpdir) / "test-ds-hex.yaml"
            with open(hex_file) as f:
                job = yaml.safe_load(f)
                
            assert job["metadata"]["name"] == "test-ds-hex"
            # Planned by cells (#124): the Job carries an upper bound of one
            # chunk per row, and the workflow patches it down to the plan.
            assert job["spec"]["completions"] == 5
            assert job["spec"]["parallelism"] == 5
            assert job["spec"]["completionMode"] == "Indexed"
    
    @pytest.mark.timeout(30)
    def test_hex_job_resolution_by_area(self):
        """Issue #98: --resolution-by-area is emitted into the hex job command in
        place of --resolution, and geometry-type auto-detection is skipped."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="byarea-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                resolution_by_area="12:8,600:6,5",
                parent_resolutions=[7, 6, 5, 4, 0],
            )
            hex_file = Path(tmpdir) / "byarea-ds-hex.yaml"
            with open(hex_file) as f:
                job = yaml.safe_load(f)
            command_str = str(job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert '--resolution-by-area "12:8,600:6,5"' in command_str
            assert "--resolution " not in command_str
            assert "--parent-resolutions 7,6,5,4,0" in command_str

    def test_resolution_by_area_rejects_bad_spec(self):
        """A malformed spec fails fast during workflow generation."""
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError):
                generate_dataset_workflow(
                    dataset_name="bad-ds",
                    source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                    bucket="test-bucket",
                    output_dir=tmpdir,
                    resolution_by_area="12:8,600:6",  # no catch-all
                )

    @pytest.mark.timeout(30)
    @pytest.mark.parametrize("polyfill", ["centre", "overlap"])
    def test_hex_job_polyfill(self, polyfill):
        """Issue #363: --polyfill overlap reaches the hex job; the default
        leaves the command as it was."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="poly-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                h3_resolution=9,
                polyfill=polyfill,
            )
            with open(Path(tmpdir) / "poly-ds-hex.yaml") as f:
                job = yaml.safe_load(f)
            command_str = str(job["spec"]["template"]["spec"]["containers"][0]["command"])
            if polyfill == "overlap":
                assert "--polyfill overlap" in command_str
            else:
                assert "--polyfill" not in command_str

    @pytest.mark.timeout(30)
    def test_overlap_polyfill_with_resolution_by_area(self):
        """--polyfill overlap and --resolution-by-area both reach the hex job."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="ov-area-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                resolution_by_area="12:8,5",
                parent_resolutions=[4, 0],
                polyfill="overlap",
            )
            with open(Path(tmpdir) / "ov-area-ds-hex.yaml") as f:
                job = yaml.safe_load(f)
            command_str = str(job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert '--resolution-by-area "12:8,5"' in command_str
            assert "--polyfill overlap" in command_str

    @pytest.mark.timeout(30)
    @pytest.mark.integration
    def test_hex_job_real_bucket(self):
        """Test hex job with real public bucket calculates proper chunking."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="mappinginequality",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="public-mappinginequality",
                output_dir=tmpdir
            )
            
            hex_file = Path(tmpdir) / "mappinginequality-hex.yaml"
            with open(hex_file) as f:
                job = yaml.safe_load(f)
                
            assert job["metadata"]["name"] == "mappinginequality-hex"
            # Upper bound of one chunk per row; the plan sets the real count (#124).
            assert job["spec"]["completions"] == 5
            assert job["spec"]["parallelism"] == 5
            assert job["spec"]["completionMode"] == "Indexed"

            # Check chunk-size is set correctly
            command = job["spec"]["template"]["spec"]["containers"][0]["command"]
            command_str = str(command)
            assert "--chunk-size 1000" in command_str

    @pytest.mark.timeout(5)
    def test_pmtiles_job_memory(self):
        """The pmtiles job takes pmtiles_memory, not hex_memory (#373)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                hex_memory="2Gi",
                pmtiles_memory="16Gi",
            )
            
            pmtiles_file = Path(tmpdir) / "test-ds-pmtiles.yaml"
            with open(pmtiles_file) as f:
                job = yaml.safe_load(f)
                
            resources = job["spec"]["template"]["spec"]["containers"][0]["resources"]
            assert resources["requests"]["memory"] == "16Gi"
            assert resources["limits"]["memory"] == "16Gi"
    
    @pytest.mark.timeout(5)
    def test_pmtiles_job_wrapdateline(self):
        """Test that pmtiles job includes -wrapdateline flag to handle antimeridian-crossing geometries."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
            )

            pmtiles_file = Path(tmpdir) / "test-ds-pmtiles.yaml"
            with open(pmtiles_file) as f:
                job = yaml.safe_load(f)

            command = job["spec"]["template"]["spec"]["containers"][0]["command"]
            command_str = str(command)
            assert "-wrapdateline" in command_str
            assert "-datelineoffset 15" in command_str

    @pytest.mark.timeout(5)
    def test_pmtiles_job_keeps_every_point_at_low_zoom(self):
        """tippecanoe must not thin points by rate below the max zoom (#319)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            with open(Path(tmpdir) / "test-ds-pmtiles.yaml") as f:
                job = yaml.safe_load(f)
            script = job["spec"]["template"]["spec"]["containers"][0]["command"][-1]
            line = next(ln for ln in script.splitlines() if ln.startswith("tippecanoe "))
            assert " -r1 " in line
            assert "$DROP_FLAGS" in line

    def test_pmtiles_job_exports_tippecanoe_max_threads(self):
        """TIPPECANOE_MAX_THREADS must be exported so the child tippecanoe sees it (#77)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
            )

            pmtiles_file = Path(tmpdir) / "test-ds-pmtiles.yaml"
            with open(pmtiles_file) as f:
                job = yaml.safe_load(f)

            command = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            # A plain (un-exported) assignment is invisible to the child process.
            assert "export TIPPECANOE_MAX_THREADS=" in command

    @pytest.mark.parametrize("quota, expected", [(256, 128), (16, 16), (6, 4), (None, 4)])
    def test_pmtiles_threads_follow_pod_quota_capped_at_128(self, monkeypatch, quota, expected):
        """Threads come from the cgroup quota, not the node's cores, and stay <= 128 (#273)."""
        import re
        from hexbuild.raster import cog
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            with open(Path(tmpdir) / "test-ds-pmtiles.yaml") as f:
                command = yaml.safe_load(f)["spec"]["template"]["spec"]["containers"][0]["command"][2]
        snippet = re.search(r'export TIPPECANOE_MAX_THREADS=\$\(python3 -c "(.*)"\)', command).group(1)
        monkeypatch.setattr(cog, "_cgroup_cpu_count", lambda: quota)
        import io, contextlib
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            exec(snippet, {})
        assert int(out.getvalue()) == expected

    def test_convert_memory_defaults_to_hex_memory_and_can_be_set(self):
        """--convert-memory sizes the convert pod; unset it keeps following --hex-memory (#275)."""
        def convert_memory(tmpdir, **kw):
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                hex_memory="16Gi",
                **kw,
            )
            with open(Path(tmpdir) / "test-ds-convert.yaml") as f:
                res = yaml.safe_load(f)["spec"]["template"]["spec"]["containers"][0]["resources"]
            return res["requests"]["memory"], res["limits"]["memory"]

        with tempfile.TemporaryDirectory() as tmpdir:
            assert convert_memory(tmpdir) == ("16Gi", "16Gi")
        with tempfile.TemporaryDirectory() as tmpdir:
            assert convert_memory(tmpdir, convert_memory="32Gi") == ("32Gi", "32Gi")

    def test_pmtiles_job_raises_open_file_limit(self):
        """Soft fd limit must be raised before tippecanoe on high-core nodes (#154)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
            )

            pmtiles_file = Path(tmpdir) / "test-ds-pmtiles.yaml"
            with open(pmtiles_file) as f:
                job = yaml.safe_load(f)

            command = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            # ulimit must precede tippecanoe, and tolerate an unraisable limit.
            assert "ulimit -n" in command
            assert command.index("ulimit -n") < command.index("tippecanoe -o")

    @pytest.mark.timeout(5)
    def test_pmtiles_max_zoom_derived_from_h3_resolution(self):
        """PMTiles max zoom defaults to h3_resolution+3; --extend-zooms removed (#133)."""
        from hexbuild.k8s.workflows import _pmtiles_max_zoom
        assert _pmtiles_max_zoom(10, None) == 13
        assert _pmtiles_max_zoom(9, None) == 12
        assert _pmtiles_max_zoom(8, None) == 11
        assert _pmtiles_max_zoom(None, None) == 13   # fallback default
        assert _pmtiles_max_zoom(10, 16) == 16       # explicit override wins

    @pytest.mark.timeout(5)
    def test_pmtiles_job_no_extend_zooms(self):
        """tippecanoe command must not contain --extend-zooms-if-still-dropping (#133)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                h3_resolution=10,
            )
            pmtiles_file = Path(tmpdir) / "test-ds-pmtiles.yaml"
            with open(pmtiles_file) as f:
                job = yaml.safe_load(f)
            command = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "--extend-zooms-if-still-dropping" not in command
            assert "-z 13" in command
            assert "$DROP_FLAGS" in command

    @pytest.mark.timeout(5)
    def test_pmtiles_max_zoom_override(self):
        """pmtiles_max_zoom kwarg overrides the H3-derived default (#133)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                h3_resolution=10,
                pmtiles_max_zoom=16,
            )
            pmtiles_file = Path(tmpdir) / "test-ds-pmtiles.yaml"
            with open(pmtiles_file) as f:
                job = yaml.safe_load(f)
            command = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "-z 16" in command

    @pytest.mark.timeout(5)
    def test_workflow_rbac(self):
        """Test RBAC configuration is generated."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                namespace="custom-ns"
            )
            
            rbac_file = Path(tmpdir) / "workflow-rbac.yaml"
            with open(rbac_file) as f:
                docs = list(yaml.safe_load_all(f))
                
            # Should have ServiceAccount, Role, and RoleBinding
            assert len(docs) == 3
            
            kinds = [doc["kind"] for doc in docs]
            assert "ServiceAccount" in kinds
            assert "Role" in kinds
            assert "RoleBinding" in kinds
            
            # Check namespace
            for doc in docs:
                assert doc["metadata"]["namespace"] == "custom-ns"

            # `kubectl patch` reads the object before it writes (#446).
            role = next(doc for doc in docs if doc["kind"] == "Role")
            verbs = {res: r["verbs"] for r in role["rules"] for res in r["resources"]}
            assert {"get", "patch"} <= set(verbs["configmaps"])
            assert "patch" not in verbs["jobs"]

    @pytest.mark.timeout(5)
    def test_repartition_job_ephemeral_storage(self):
        """Repartition job must request ephemeral-storage to avoid eviction on large datasets."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            job_file = Path(tmpdir) / "test-ds-repartition.yaml"
            with open(job_file) as f:
                job = yaml.safe_load(f)
            resources = job["spec"]["template"]["spec"]["containers"][0]["resources"]
            assert resources["requests"]["ephemeral-storage"] == "50Gi"
            assert resources["limits"]["ephemeral-storage"] == "50Gi"

    @pytest.mark.timeout(5)
    def test_repartition_job_custom_ephemeral_storage(self):
        """--repartition-storage should override the default ephemeral-storage value."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                repartition_storage="400Gi",
            )
            job_file = Path(tmpdir) / "test-ds-repartition.yaml"
            with open(job_file) as f:
                job = yaml.safe_load(f)
            resources = job["spec"]["template"]["spec"]["containers"][0]["resources"]
            assert resources["requests"]["ephemeral-storage"] == "400Gi"
            assert resources["limits"]["ephemeral-storage"] == "400Gi"

    @pytest.mark.timeout(5)
    def test_repartition_job_memory(self):
        """repartition_memory controls pod memory and DuckDB memory_limit (85%)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                repartition_memory="64Gi",
            )
            job_file = Path(tmpdir) / "test-ds-repartition.yaml"
            with open(job_file) as f:
                job = yaml.safe_load(f)
            resources = job["spec"]["template"]["spec"]["containers"][0]["resources"]
            assert resources["requests"]["memory"] == "64Gi"
            assert resources["limits"]["memory"] == "64Gi"
            # DuckDB limit should be 85% = 54GiB
            command = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "--memory-limit 54GiB" in command


class TestCalculateChunking:
    """Issue #144: right-size hex `completions` to the chunks that hold data
    instead of shredding small datasets into ~max_completions tiny pods."""

    def test_small_dataset_uses_few_chunks(self):
        """5,697 features -> 6 chunks of 1000, not ~200 tiny pods (the #144 repro)."""
        from hexbuild.k8s.workflows import _calculate_chunking
        chunk_size, completions, parallelism = _calculate_chunking(5697, max_completions=200)
        assert chunk_size == 1000
        assert completions == 6
        assert parallelism == 6

    def test_tiny_dataset_is_single_chunk(self):
        """A handful of features -> one pod, not one pod per feature."""
        from hexbuild.k8s.workflows import _calculate_chunking
        assert _calculate_chunking(5, max_completions=200) == (1000, 1, 1)

    def test_large_dataset_caps_at_max_completions(self):
        """Beyond max_completions*target, chunk_size grows to cap completions."""
        from hexbuild.k8s.workflows import _calculate_chunking
        # 711,583 features: target-1000 would need 712 > 200 chunks, so chunk_size
        # grows to ceil(711583/200)=3558, completions caps at 200.
        chunk_size, completions, parallelism = _calculate_chunking(711583, max_completions=200)
        assert chunk_size == 3558
        assert completions == 200
        assert parallelism == 50
        # Crucially, completions*chunk_size still covers every feature (no #170 truncation).
        assert completions * chunk_size >= 711583

    def test_boundary_at_target_times_max_completions(self):
        """Exactly max_completions*target features stays at the target chunk size."""
        from hexbuild.k8s.workflows import _calculate_chunking
        assert _calculate_chunking(200000, max_completions=200) == (1000, 200, 50)
        # One more feature tips chunk_size up so completions stays <= max.
        chunk_size, completions, _ = _calculate_chunking(200001, max_completions=200)
        assert completions <= 200
        assert chunk_size * completions >= 200001

    def test_covers_all_features_across_scales(self):
        """completions*chunk_size must always cover the dataset (no silent drop)."""
        from hexbuild.k8s.workflows import _calculate_chunking
        for n in (1, 5, 999, 1000, 1001, 5697, 199999, 200000, 200001, 1_000_000):
            chunk_size, completions, parallelism = _calculate_chunking(n, max_completions=200)
            assert completions >= 1
            assert completions <= 200
            assert chunk_size * completions >= n, f"n={n} not fully covered"


class TestChunkSizeOverride:
    """Issue #237: the 1000-feature target was unreachable from `workflow`, so a
    dataset of few but enormous features always ran as a single hex pod."""

    ECOREGIONS = 847  # the issue's source; production runs it at 5 per chunk

    def _generate(self, mocker, tmpdir, features, **kwargs):
        mocker.patch('hexbuild.k8s.workflows._count_source_features',
                     return_value=features)
        generate_dataset_workflow(
            dataset_name="ecoregion",
            source_urls="https://example.com/ecoregions.gdb",
            bucket="test-bucket",
            output_dir=tmpdir,
            h3_resolution=8,
            **kwargs,
        )
        with open(Path(tmpdir) / "ecoregion-hex.yaml") as f:
            return yaml.safe_load(f)

    @staticmethod
    def _hex_command(job):
        return str(job["spec"]["template"]["spec"]["containers"][0])

    def test_target_is_honoured_below_the_default(self):
        from hexbuild.k8s.workflows import _calculate_chunking
        assert _calculate_chunking(847, max_completions=200,
                                   target_chunk_size=5) == (5, 170, 50)

    @pytest.mark.timeout(10)
    def test_small_count_large_feature_dataset_fans_out(self, mocker, capsys):
        """The #237 MRE: 170 completions of 5, as the hand-tuned manifest runs."""
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._generate(mocker, tmpdir, self.ECOREGIONS, chunk_size=5)
        assert job["spec"]["completions"] == 170
        assert job["spec"]["parallelism"] == 50
        assert "--chunk-size 5 " in self._hex_command(job)
        assert "⚠" not in capsys.readouterr().out

    @pytest.mark.timeout(10)
    def test_an_explicit_size_turns_planning_off(self, mocker):
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._generate(mocker, tmpdir, self.ECOREGIONS, chunk_size=5)
            assert not (Path(tmpdir) / "ecoregion-plan.yaml").exists()
            workflow = (Path(tmpdir) / "workflow.yaml").read_text()
        assert "--plan" not in self._hex_command(job)
        assert "ecoregion-plan" not in workflow

    @pytest.mark.timeout(10)
    def test_size_and_budget_are_alternatives(self, mocker):
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="alternatives"):
                self._generate(mocker, tmpdir, self.ECOREGIONS, chunk_size=5,
                               cells_per_chunk=1e6)


    @pytest.mark.timeout(10)
    def test_raising_an_explicit_size_is_reported(self, mocker, capsys):
        """max_completions still wins, but an explicit memory decision is not
        overridden silently."""
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._generate(mocker, tmpdir, 10_000, chunk_size=5,
                                 max_completions=200)
        assert job["spec"]["completions"] == 200
        assert "--chunk-size 50 " in self._hex_command(job)
        out = capsys.readouterr().out
        assert "--chunk-size 5 would need 2,000 completions" in out
        assert "raised to 50" in out

    @pytest.mark.timeout(10)
    def test_nonpositive_size_is_refused_before_counting(self, mocker):
        count = mocker.patch('hexbuild.k8s.workflows._count_source_features')
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="chunk_size"):
                generate_dataset_workflow(
                    dataset_name="ecoregion",
                    source_urls="https://example.com/ecoregions.gdb",
                    bucket="test-bucket", output_dir=tmpdir, chunk_size=0,
                )
        count.assert_not_called()


class TestPlannedHexWorkflow:
    """Issue #124: by default a plan step sizes hex chunks by estimated cells."""

    def _generate(self, mocker, tmpdir, features=847, **kwargs):
        mocker.patch('hexbuild.k8s.workflows._count_source_features',
                     return_value=features)
        generate_dataset_workflow(
            dataset_name="eco/regions",
            source_urls="https://example.com/ecoregions.gdb",
            bucket="test-bucket",
            output_dir=tmpdir,
            h3_resolution=8,
            **kwargs,
        )
        out = Path(tmpdir)
        return {name: out / f"eco-regions-{name}.yaml"
                for name in ("plan", "hex", "convert")} | {"workflow": out / "workflow.yaml"}

    @pytest.mark.timeout(10)
    def test_plan_job_reads_the_geoparquet_and_writes_outside_chunks(self, mocker):
        with tempfile.TemporaryDirectory() as tmpdir:
            files = self._generate(mocker, tmpdir, cells_per_chunk=2e6)
            plan = yaml.safe_load(files["plan"].read_text())
            hex_job = yaml.safe_load(files["hex"].read_text())
        container = plan["spec"]["template"]["spec"]["containers"][0]
        cmd = container["command"][-1]
        assert "hexbuild vector-plan --input s3://test-bucket/eco/regions.parquet" in cmd
        # Not under chunks/: repartition reads chunks/*.parquet as hex output.
        assert "--output s3://test-bucket/eco/regions/_hex_plan.parquet" in cmd
        assert "--resolution 8" in cmd and "--cells-per-chunk 2000000" in cmd
        assert "--max-chunks 200" in cmd
        assert container["terminationMessagePolicy"] == "File"
        assert "priorityClassName" not in plan["spec"]["template"]["spec"]
        hex_cmd = str(hex_job["spec"]["template"]["spec"]["containers"][0]["command"])
        assert "--plan s3://test-bucket/eco/regions/_hex_plan.parquet" in hex_cmd

    @pytest.mark.timeout(10)
    def test_hex_job_is_an_upper_bound_the_workflow_resizes(self, mocker):
        with tempfile.TemporaryDirectory() as tmpdir:
            files = self._generate(mocker, tmpdir, max_parallelism=30)
            hex_job = yaml.safe_load(files["hex"].read_text())
            workflow = yaml.safe_load(files["workflow"].read_text())
            configmap = (Path(tmpdir) / "configmap.yaml").read_text() \
                if (Path(tmpdir) / "configmap.yaml").exists() else ""
        assert hex_job["spec"]["completions"] == 200
        script = workflow["spec"]["template"]["spec"]["containers"][0]["args"][0]
        # convert -> plan -> hex, and the hex Job is patched to the plan.
        assert script.index("eco-regions-convert.yaml") < script.index("eco-regions-plan.yaml") \
            < script.index("eco-regions-hex.yaml")
        assert "terminated.message" in script
        assert "kubectl patch --local -f /yamls/eco-regions-hex.yaml" in script
        assert "CHUNKS < 30 ? CHUNKS : 30" in script
        assert "refusing to guess" in script
        if configmap:
            assert "eco-regions-plan.yaml" in configmap

    @pytest.mark.timeout(10)
    def test_upper_bound_never_exceeds_the_row_count(self, mocker):
        with tempfile.TemporaryDirectory() as tmpdir:
            files = self._generate(mocker, tmpdir, features=12)
            hex_job = yaml.safe_load(files["hex"].read_text())
            plan = yaml.safe_load(files["plan"].read_text())
        assert hex_job["spec"]["completions"] == 12
        assert "--max-chunks 12" in plan["spec"]["template"]["spec"]["containers"][0]["command"][-1]

    @pytest.mark.timeout(10)
    def test_resolution_by_area_reaches_the_plan(self, mocker):
        with tempfile.TemporaryDirectory() as tmpdir:
            mocker.patch('hexbuild.k8s.workflows._count_source_features',
                         return_value=100)
            generate_dataset_workflow(
                dataset_name="byarea", source_urls="https://example.com/x.gdb",
                bucket="b", output_dir=tmpdir,
                resolution_by_area="12:8,600:6,5", parent_resolutions=[7, 6, 5, 4, 0],
            )
            cmd = yaml.safe_load((Path(tmpdir) / "byarea-plan.yaml").read_text())[
                "spec"]["template"]["spec"]["containers"][0]["command"][-1]
        assert '--resolution-by-area "12:8,600:6,5"' in cmd

    @pytest.mark.timeout(10)
    def test_nonpositive_budget_is_refused(self, mocker):
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="cells_per_chunk"):
                self._generate(mocker, tmpdir, cells_per_chunk=0)


class TestSimplifyToleranceWiring:
    """Issue #132: --simplify-tolerance reaches the generated convert job command."""

    def test_convert_job_includes_simplify_flag(self, monkeypatch):
        import hexbuild.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="simp-ds",
                source_url="https://example.com/big.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                h3_resolution=10,           # skip network geometry detection
                simplify_tolerance=0.0001,
            )
            convert_yaml = yaml.safe_load(open(Path(tmpdir) / "simp-ds-convert.yaml"))
            cmd = str(convert_yaml["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "--simplify-tolerance 0.0001" in cmd

    def test_convert_job_omits_flag_by_default(self, monkeypatch):
        import hexbuild.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="nosimp-ds",
                source_url="https://example.com/big.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
                h3_resolution=10,
            )
            convert_yaml = yaml.safe_load(open(Path(tmpdir) / "nosimp-ds-convert.yaml"))
            cmd = str(convert_yaml["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "--simplify-tolerance" not in cmd


class TestEdgeCases:
    """Test edge cases and error handling."""
    
    @pytest.mark.timeout(5)
    def test_invalid_dataset_name(self):
        """Test with dataset name containing special characters."""
        with tempfile.TemporaryDirectory() as tmpdir:
            # Should handle this gracefully
            generate_dataset_workflow(
                dataset_name="my-dataset-2024",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir
            )
            
            # Check files were created
            assert (Path(tmpdir) / "my-dataset-2024-convert.yaml").exists()
    
    @pytest.mark.timeout(5)
    def test_output_dir_created(self):
        """Test that output directory is created if it doesn't exist."""
        with tempfile.TemporaryDirectory() as tmpdir:
            output_dir = Path(tmpdir) / "subdir" / "workflow"
            
            generate_dataset_workflow(
                dataset_name="test-ds",
                source_url="https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg",
                bucket="test-bucket",
                output_dir=str(output_dir)
            )
            
            assert output_dir.exists()
            assert (output_dir / "test-ds-convert.yaml").exists()

    @pytest.mark.timeout(10)
    def test_multi_source_workflow(self, mocker):
        """Test generating workflow with multiple source URLs."""
        # Mock feature counting to avoid trying to access non-existent URLs
        mocker.patch('hexbuild.k8s.workflows._count_source_features', return_value=10000)
        
        with tempfile.TemporaryDirectory() as tmpdir:
            # Test with list of URLs
            generate_dataset_workflow(
                dataset_name="multi-test",
                source_urls=[
                    "https://example.com/region1.shp",
                    "https://example.com/region2.shp",
                    "https://example.com/region3.shp"
                ],
                bucket="test-bucket",
                output_dir=tmpdir,
                namespace="test-ns"
            )
            
            output_path = Path(tmpdir)
            convert_file = output_path / "multi-test-convert.yaml"
            
            assert convert_file.exists(), "Convert job file should exist"
            
            # Verify YAML is valid
            with open(convert_file) as f:
                job = yaml.safe_load(f)
            
            # Check that the command contains all three source URLs
            container_spec = job["spec"]["template"]["spec"]["containers"][0]
            command_str = str(container_spec)
            
            assert "region1.shp" in command_str
            assert "region2.shp" in command_str
            assert "region3.shp" in command_str
            
    @pytest.mark.timeout(10)
    def test_single_source_as_string(self, mocker):
        """Test that single source URL as string still works (backwards compatibility)."""
        # Mock feature counting to avoid trying to access non-existent URLs
        mocker.patch('hexbuild.k8s.workflows._count_source_features', return_value=5000)
        
        with tempfile.TemporaryDirectory() as tmpdir:
            # Test with single string URL (not a list)
            generate_dataset_workflow(
                dataset_name="single-test",
                source_urls="https://example.com/single.shp",
                bucket="test-bucket",
                output_dir=tmpdir,
                namespace="test-ns"
            )
            
            output_path = Path(tmpdir)
            convert_file = output_path / "single-test-convert.yaml"
            
            assert convert_file.exists(), "Convert job file should exist"
            
            # Verify YAML is valid
            with open(convert_file) as f:
                job = yaml.safe_load(f)
            
            # Check that the command contains the source URL
            container_spec = job["spec"]["template"]["spec"]["containers"][0]
            command_str = str(container_spec)
            
            assert "single.shp" in command_str

    @pytest.mark.timeout(10)
    def test_uncountable_source_fails_without_writing_a_workflow(self, mocker):
        """A source that can't be counted is an error, not a made-up 200-way
        fan-out (issue #235), and nothing is written."""
        mocker.patch(
            'hexbuild.k8s.workflows._count_source_features',
            side_effect=Exception("ogrinfo returned non-zero exit status 1"),
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            out = Path(tmpdir) / "wf"
            with pytest.raises(ValueError) as exc:
                generate_dataset_workflow(
                    dataset_name="fallback-test",
                    source_urls="https://example.com/missing.gdb",
                    bucket="test-bucket",
                    output_dir=str(out),
                    max_completions=200,
                )
            msg = str(exc.value)
            assert "missing.gdb" in msg
            assert "--expect-features" in msg
            # The old warning advertised --chunk-size as the remedy, which it
            # is not for a source that can't be read (#237 added the flag later).
            assert "--chunk-size" not in msg
            assert not out.exists() or not any(out.iterdir())

    @pytest.mark.timeout(10)
    def test_uncountable_source_sized_by_expect_features(self, mocker):
        """With --expect-features, an uncountable source is sized by that
        count rather than rejected (issue #235)."""
        mocker.patch(
            'hexbuild.k8s.workflows._count_source_features',
            side_effect=Exception("ogrinfo returned non-zero exit status 1"),
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="fallback-test",
                source_urls="https://example.com/not-uploaded-yet.gdb",
                bucket="test-bucket",
                output_dir=tmpdir,
                max_completions=200,
                expect_features=50,
            )
            with open(Path(tmpdir) / "fallback-test-hex.yaml") as f:
                job = yaml.safe_load(f)
            # Bounded by the expected 50 rows, not by max_completions.
            assert job["spec"]["completions"] == 50


class TestRasterWorkflowGeneration:
    """Tests for generate_raster_workflow(), especially the multi-tile mosaic path."""

    SOURCE_URL = "https://example.com/tile.tif"
    TILE_URLS = [
        "https://example.com/zone12-tile1.tif",
        "https://example.com/zone12-tile2.tif",
        "https://example.com/zone13-tile1.tif",
    ]

    def _load_yaml(self, path):
        with open(path) as f:
            return yaml.safe_load(f)

    @pytest.mark.timeout(5)
    def test_single_url_no_preprocess_job(self):
        """Single source URL → no preprocess-cog.yaml should be generated."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-raster",
                source_urls=self.SOURCE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            assert not (Path(tmpdir) / "test-raster-preprocess-cog.yaml").exists()
            assert (Path(tmpdir) / "test-raster-hex.yaml").exists()

    @pytest.mark.timeout(5)
    def test_multi_url_generates_preprocess_job(self):
        """Multiple source URLs → preprocess-cog.yaml should be generated."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            assert (Path(tmpdir) / "test-mosaic-preprocess-cog.yaml").exists()
            assert (Path(tmpdir) / "test-mosaic-hex.yaml").exists()

    @pytest.mark.timeout(5)
    def test_target_extent_triggers_preprocess(self):
        """Single URL + target_extent → preprocess-cog.yaml should be generated."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-clip",
                source_urls=self.SOURCE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                target_extent=(-111.1, 40.9, -104.0, 45.1),
            )
            assert (Path(tmpdir) / "test-clip-preprocess-cog.yaml").exists()

    @pytest.mark.timeout(5)
    def test_band_triggers_preprocess(self):
        """Single URL + band → preprocess-cog.yaml should be generated."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-band",
                source_urls=self.SOURCE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                band=4,
            )
            assert (Path(tmpdir) / "test-band-preprocess-cog.yaml").exists()

    @pytest.mark.timeout(5)
    def test_preprocess_job_all_input_urls_present(self):
        """Preprocess job command must include all source tile URLs."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            job = self._load_yaml(Path(tmpdir) / "test-mosaic-preprocess-cog.yaml")
            command_str = str(job["spec"]["template"]["spec"]["containers"][0]["command"])
            for url in self.TILE_URLS:
                assert url in command_str, f"Expected tile URL {url!r} in preprocess command"

    @pytest.mark.timeout(5)
    def test_preprocess_job_output_cog_url(self):
        """Preprocess job command must reference the correct S3 output COG URL."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,
                bucket="my-bucket",
                output_dir=tmpdir,
            )
            job = self._load_yaml(Path(tmpdir) / "test-mosaic-preprocess-cog.yaml")
            command_str = str(job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "s3://my-bucket/test-mosaic-cog.tif" in command_str

    @pytest.mark.timeout(5)
    def test_preprocess_job_custom_cog_name(self):
        """output_cog_name overrides the default COG filename."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,
                bucket="my-bucket",
                output_dir=tmpdir,
                output_cog_name="custom-name.tif",
            )
            job = self._load_yaml(Path(tmpdir) / "test-mosaic-preprocess-cog.yaml")
            command_str = str(job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "s3://my-bucket/custom-name.tif" in command_str

    @pytest.mark.timeout(5)
    def test_preprocess_job_resources(self):
        """Preprocess job must request sufficient CPU/memory/storage for mosaicking."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            job = self._load_yaml(Path(tmpdir) / "test-mosaic-preprocess-cog.yaml")
            resources = job["spec"]["template"]["spec"]["containers"][0]["resources"]
            assert resources["requests"]["cpu"] == "8"
            assert resources["requests"]["memory"] == "32Gi"
            assert resources["requests"]["ephemeral-storage"] == "50Gi"

    @pytest.mark.timeout(5)
    def test_preprocess_job_target_extent_flag(self):
        """target_extent should appear in preprocess job command as --target-extent."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-clip",
                source_urls=self.SOURCE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                target_extent=(-111.1, 40.9, -104.0, 45.1),
            )
            job = self._load_yaml(Path(tmpdir) / "test-clip-preprocess-cog.yaml")
            command_str = str(job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "--target-extent" in command_str
            assert "-111.1" in command_str
            assert "45.1" in command_str

    @pytest.mark.timeout(5)
    def test_preprocess_job_band_flag(self):
        """band should appear in preprocess job command as --band."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-band",
                source_urls=self.SOURCE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                band=4,
            )
            job = self._load_yaml(Path(tmpdir) / "test-band-preprocess-cog.yaml")
            command_str = str(job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "--band 4" in command_str

    @pytest.mark.timeout(5)
    def test_preprocess_job_multi_value_nodata_and_hex_resampling(self):
        """Categorical multi-fill nodata + reducer flow into the COG step (issue #108)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,
                bucket="test-bucket",
                output_dir=tmpdir,
                nodata_value="-9999,-1111,32767",
                hex_resampling="mode",
            )
            job = self._load_yaml(Path(tmpdir) / "test-mosaic-preprocess-cog.yaml")
            cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert '--nodata "-9999,-1111,32767"' in cmd
            assert "--hex-resampling mode" in cmd
            # A categorical source warps with nearest, never bilinear (#272).
            # The trailing continuation is a regression guard: the appended
            # flags must stay part of the same shell command.
            assert "--resampling nearest \\\n" in cmd
            assert "bilinear" not in cmd

    @pytest.mark.timeout(5)
    def test_preprocess_job_continuous_source_keeps_bilinear(self):
        """A continuous (mean) source still warps bilinear (#272 only changes categorical)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,
                bucket="test-bucket",
                output_dir=tmpdir,
                hex_resampling="mean",
            )
            job = self._load_yaml(Path(tmpdir) / "test-mosaic-preprocess-cog.yaml")
            cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "--resampling bilinear \\\n" in cmd

    @pytest.mark.timeout(5)
    def test_preprocess_job_single_value_nodata_normalized(self):
        """A single float nodata renders as a clean integer string, no trailing .0."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,
                bucket="test-bucket",
                output_dir=tmpdir,
                nodata_value=255.0,
            )
            job = self._load_yaml(Path(tmpdir) / "test-mosaic-preprocess-cog.yaml")
            cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert '--nodata "255"' in cmd

    @pytest.mark.timeout(5)
    def test_hex_job_emits_multi_value_nodata(self):
        """The hex job excludes every fill code (issue #108)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-raster",
                source_urls=self.SOURCE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                nodata_value="-9999,-1111,32767",
            )
            hex_job = self._load_yaml(Path(tmpdir) / "test-raster-hex.yaml")
            cmd = hex_job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert '--nodata "-9999,-1111,32767"' in cmd

    @pytest.mark.timeout(5)
    def test_hex_job_gets_primary_nodata_when_preprocess(self):
        """When a COG preprocess collapses fills, the hex job needs only the primary value."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,  # multi-tile → preprocess-cog runs
                bucket="test-bucket",
                output_dir=tmpdir,
                nodata_value="-9999,-1111,32767",
            )
            # Preprocess collapses all fills → COG carries one nodata.
            pre = self._load_yaml(Path(tmpdir) / "test-mosaic-preprocess-cog.yaml")
            pre_cmd = pre["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert '--nodata "-9999,-1111,32767"' in pre_cmd
            # Hex only excludes the primary; it must not re-remap the full list.
            hex_job = self._load_yaml(Path(tmpdir) / "test-mosaic-hex.yaml")
            hex_cmd = hex_job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert '--nodata "-9999"' in hex_cmd
            assert "-1111" not in hex_cmd

    @pytest.mark.timeout(5)
    def test_hex_job_reads_from_cog_when_preprocess(self):
        """When preprocess is needed, hex job should read from the intermediate COG, not source URLs."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,
                bucket="my-bucket",
                output_dir=tmpdir,
            )
            hex_job = self._load_yaml(Path(tmpdir) / "test-mosaic-hex.yaml")
            command_str = str(hex_job["spec"]["template"]["spec"]["containers"][0]["command"])
            # Hex job should reference the intermediate COG, not individual tile URLs
            assert "s3://my-bucket/test-mosaic-cog.tif" in command_str
            for url in self.TILE_URLS:
                assert url not in command_str, f"Hex job should not reference source tile {url!r}"

    @pytest.mark.timeout(5)
    def test_hex_job_reads_from_source_when_no_preprocess(self):
        """When no preprocess needed, hex job should reference the source URL directly."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-raster",
                source_urls=self.SOURCE_URL,
                bucket="my-bucket",
                output_dir=tmpdir,
            )
            hex_job = self._load_yaml(Path(tmpdir) / "test-raster-hex.yaml")
            command_str = str(hex_job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert self.SOURCE_URL in command_str

    @pytest.mark.timeout(5)
    def test_hex_resampling_default_in_hex_command(self):
        """Hex job command should include --hex-resampling with the default 'mean'."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-raster",
                source_urls=self.SOURCE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            hex_job = self._load_yaml(Path(tmpdir) / "test-raster-hex.yaml")
            command_str = str(hex_job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "--hex-resampling mean" in command_str

    @pytest.mark.timeout(5)
    def test_hex_resampling_mode_propagates_to_hex_command(self):
        """hex_resampling='mode' should appear in the generated hex job command (issue #80)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-categorical",
                source_urls=self.SOURCE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                hex_resampling="mode",
            )
            hex_job = self._load_yaml(Path(tmpdir) / "test-categorical-hex.yaml")
            command_str = str(hex_job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "--hex-resampling mode" in command_str

    @pytest.mark.timeout(5)
    def test_raster_workflow_backwards_compat_string(self):
        """source_urls accepts a plain string for backwards compatibility."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="compat-test",
                source_urls="https://example.com/data.tif",
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            assert (Path(tmpdir) / "compat-test-hex.yaml").exists()
            assert not (Path(tmpdir) / "compat-test-preprocess-cog.yaml").exists()

    @pytest.mark.timeout(5)
    def test_non_cog_single_url_triggers_preprocess(self):
        """Single non-COG source URL should auto-trigger preprocess-cog step."""
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as tmpdir:
            with patch("hexbuild.raster.cog.is_cog", return_value=False):
                generate_raster_workflow(
                    dataset_name="test-noncog",
                    source_urls=self.SOURCE_URL,
                    bucket="test-bucket",
                    output_dir=tmpdir,
                )
            assert (Path(tmpdir) / "test-noncog-preprocess-cog.yaml").exists()
            assert (Path(tmpdir) / "test-noncog-hex.yaml").exists()
            # Hex job should read from the intermediate COG, not the raw source
            job = self._load_yaml(Path(tmpdir) / "test-noncog-hex.yaml")
            command_str = str(job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "s3://test-bucket/test-noncog-cog.tif" in command_str
            assert self.SOURCE_URL not in command_str

    @pytest.mark.timeout(5)
    def test_configmap_includes_preprocess_step(self):
        """ConfigMap workflow script should reference the preprocess-cog job when needed."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            configmap = self._load_yaml(Path(tmpdir) / "configmap.yaml")
            script = str(configmap)
            assert "preprocess-cog" in script

    @pytest.mark.timeout(5)
    def test_configmap_excludes_preprocess_step_for_single_url(self):
        """ConfigMap workflow script should NOT reference preprocess-cog for single-URL case."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-raster",
                source_urls=self.SOURCE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            configmap = self._load_yaml(Path(tmpdir) / "configmap.yaml")
            script = str(configmap)
            assert "preprocess-cog" not in script

    @pytest.mark.timeout(5)
    def test_preprocess_job_no_gpu_affinity(self):
        """Preprocess job must avoid GPU nodes (CPU-only GDAL workload)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="test-mosaic",
                source_urls=self.TILE_URLS,
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            job = self._load_yaml(Path(tmpdir) / "test-mosaic-preprocess-cog.yaml")
            affinity = job["spec"]["template"]["spec"]["affinity"]
            # Preferred, not required: a default-priority pod may still use a
            # GPU node's CPU when nothing else is free (#421).
            terms = affinity["nodeAffinity"]["preferredDuringSchedulingIgnoredDuringExecution"]
            assert "requiredDuringSchedulingIgnoredDuringExecution" not in affinity["nodeAffinity"]
            exprs = [e for term in terms for e in term["preference"]["matchExpressions"]]
            gpu_expr = next(
                (e for e in exprs if "pci-10de" in e.get("key", "")), None
            )
            assert gpu_expr is not None, "Should have GPU node avoidance affinity"
            assert gpu_expr["operator"] == "NotIn"


FIXTURE_URL = "https://s3-west.nrp-nautilus.io/public-test/fixtures/test-fixture.gpkg"


class TestClusterConfig:
    """Test cluster configuration customization."""

    def _all_env_vars(self, job):
        return job["spec"]["template"]["spec"]["containers"][0]["env"]

    def _env_value(self, env_list, name):
        for e in env_list:
            if e["name"] == name:
                return e.get("value") or e.get("valueFrom")
        return None

    @pytest.mark.timeout(5)
    def test_default_config_produces_nrp_values(self):
        """Default config should produce the same NRP-specific values as before."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="cfg-test",
                source_url=FIXTURE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            job = yaml.safe_load(open(Path(tmpdir) / "cfg-test-convert.yaml"))
        env = self._all_env_vars(job)
        assert self._env_value(env, "AWS_S3_ENDPOINT") == "rook-ceph-rgw-nautiluss3.rook"
        assert self._env_value(env, "AWS_PUBLIC_ENDPOINT") == "s3-west.nrp-nautilus.io"
        assert self._env_value(env, "AWS_ACCESS_KEY_ID") == {"secretKeyRef": {"name": "aws", "key": "AWS_ACCESS_KEY_ID"}}

    @pytest.mark.timeout(5)
    def test_custom_s3_endpoint(self):
        """--s3-endpoint should propagate to all job specs."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="cfg-test",
                source_url=FIXTURE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                s3_endpoint="minio.my-cluster.local",
                s3_public_endpoint="s3.my-cluster.io",
            )
            for job_file in ["cfg-test-convert.yaml", "cfg-test-hex.yaml", "cfg-test-repartition.yaml"]:
                job = yaml.safe_load(open(Path(tmpdir) / job_file))
                env = self._all_env_vars(job)
                assert self._env_value(env, "AWS_S3_ENDPOINT") == "minio.my-cluster.local", job_file
                assert self._env_value(env, "AWS_PUBLIC_ENDPOINT") == "s3.my-cluster.io", job_file

    @pytest.mark.timeout(5)
    def test_custom_s3_secret_name(self):
        """--s3-secret-name should change the secretKeyRef in all job specs."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="cfg-test",
                source_url=FIXTURE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                s3_secret_name="my-bucket-creds",
            )
            for job_file in ["cfg-test-convert.yaml", "cfg-test-hex.yaml"]:
                job = yaml.safe_load(open(Path(tmpdir) / job_file))
                env = self._all_env_vars(job)
                ref = self._env_value(env, "AWS_ACCESS_KEY_ID")
                assert ref["secretKeyRef"]["name"] == "my-bucket-creds", job_file

    @pytest.mark.timeout(5)
    def test_custom_rclone_secret_name(self):
        """--rclone-secret-name should change the volume secretName in setup-bucket and repartition."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="cfg-test",
                source_url=FIXTURE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                rclone_secret_name="my-rclone-secret",
            )
            for job_file in ["cfg-test-setup-bucket.yaml", "cfg-test-repartition.yaml"]:
                job = yaml.safe_load(open(Path(tmpdir) / job_file))
                volumes = job["spec"]["template"]["spec"]["volumes"]
                rclone_vol = next(v for v in volumes if v["name"] == "rclone-config")
                assert rclone_vol["secret"]["secretName"] == "my-rclone-secret", job_file

    @pytest.mark.timeout(5)
    def test_custom_rclone_remote(self):
        """--rclone-remote should appear in setup-bucket command and pmtiles upload."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="cfg-test",
                source_url=FIXTURE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                rclone_remote="my-remote",
            )
            setup_job = yaml.safe_load(open(Path(tmpdir) / "cfg-test-setup-bucket.yaml"))
            cmd = str(setup_job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "--remote my-remote" in cmd

            pmtiles_job = yaml.safe_load(open(Path(tmpdir) / "cfg-test-pmtiles.yaml"))
            cmd = str(pmtiles_job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "my-remote:" in cmd

    @pytest.mark.timeout(5)
    def test_custom_priority_class(self):
        """--priority-class should appear in all pod specs."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="cfg-test",
                source_url=FIXTURE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                priority_class="standard",
            )
            for job_file in ["cfg-test-convert.yaml", "cfg-test-hex.yaml"]:
                job = yaml.safe_load(open(Path(tmpdir) / job_file))
                pod_spec = job["spec"]["template"]["spec"]
                assert pod_spec.get("priorityClassName") == "standard", job_file

    @pytest.mark.timeout(5)
    def test_empty_priority_class_omits_field(self):
        """Empty --priority-class should omit priorityClassName from pod specs."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="cfg-test",
                source_url=FIXTURE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                priority_class="",
            )
            job = yaml.safe_load(open(Path(tmpdir) / "cfg-test-convert.yaml"))
            pod_spec = job["spec"]["template"]["spec"]
            assert "priorityClassName" not in pod_spec

    @pytest.mark.timeout(5)
    def test_node_affinity_none_omits_affinity(self):
        """--node-affinity none should omit affinity from all pod specs."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="cfg-test",
                source_url=FIXTURE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                node_affinity="none",
            )
            for job_file in ["cfg-test-convert.yaml", "cfg-test-hex.yaml", "cfg-test-repartition.yaml"]:
                job = yaml.safe_load(open(Path(tmpdir) / job_file))
                pod_spec = job["spec"]["template"]["spec"]
                assert "affinity" not in pod_spec, f"{job_file} should not have affinity"

    @pytest.mark.timeout(5)
    def test_raster_workflow_custom_config(self):
        """Raster workflow should also respect cluster config overrides."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="raster-cfg",
                source_urls="https://example.com/tile.tif",
                bucket="test-bucket",
                output_dir=tmpdir,
                s3_endpoint="minio.internal",
                s3_secret_name="minio-creds",
                node_affinity="none",
            )
            hex_job = yaml.safe_load(open(Path(tmpdir) / "raster-cfg-hex.yaml"))
            env = self._all_env_vars(hex_job)
            assert self._env_value(env, "AWS_S3_ENDPOINT") == "minio.internal"
            ref = self._env_value(env, "AWS_ACCESS_KEY_ID")
            assert ref["secretKeyRef"]["name"] == "minio-creds"
            pod_spec = hex_job["spec"]["template"]["spec"]
            assert "affinity" not in pod_spec

    @pytest.mark.timeout(5)
    def test_raster_hex_job_mounts_rclone_config(self):
        """Hex job must mount rclone-config so _localize_input can rclone-copy the COG (issue #99)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="raster-cfg",
                source_urls="https://example.com/tile.tif",
                bucket="test-bucket",
                output_dir=tmpdir,
                rclone_secret_name="my-rclone-secret",
            )
            hex_job = yaml.safe_load(open(Path(tmpdir) / "raster-cfg-hex.yaml"))
            pod_spec = hex_job["spec"]["template"]["spec"]
            rclone_vol = next(v for v in pod_spec["volumes"] if v["name"] == "rclone-config")
            assert rclone_vol["secret"]["secretName"] == "my-rclone-secret"
            mount = next(
                m for m in pod_spec["containers"][0]["volumeMounts"]
                if m["name"] == "rclone-config"
            )
            assert mount["mountPath"] == "/root/.config/rclone"


class TestProfileLoading:
    """Tests for load_profile() and cluster_config_from_args()."""

    @pytest.mark.timeout(5)
    def test_load_builtin_nrp_profile(self):
        """Built-in 'nrp' profile loads and has expected NRP values."""
        profile = load_profile("nrp")
        assert profile["s3_endpoint"] == "rook-ceph-rgw-nautiluss3.rook"
        assert profile["s3_public_endpoint"] == "s3-west.nrp-nautilus.io"
        assert profile["s3_secret_name"] == "aws"
        assert profile["rclone_remote"] == "nrp"
        # Deliberately empty, i.e. no priorityClassName, i.e. default priority
        # 0. On NRP `opportunistic` is -2000000000 and preemption exposure
        # scales with pod runtime, so it was the wrong default for the
        # multi-hour pods this profile mostly generates (issue #201).
        assert profile["priority_class"] == ""
        # Except for short chunked fan-outs (#395)
        assert profile["short_unit_priority_class"] == "opportunistic"
        assert profile["node_affinity"] == "gpu-avoid"

    @pytest.mark.timeout(5)
    def test_load_profile_from_path(self):
        """load_profile() accepts a path to a YAML file."""
        profile_data = {
            "name": "test-cluster",
            "s3_endpoint": "minio.test.local",
            "s3_public_endpoint": "minio.test.io",
            "s3_secret_name": "test-creds",
            "rclone_remote": "test",
            "priority_class": "",
            "node_affinity": "none",
        }
        with tempfile.NamedTemporaryFile(suffix=".yaml", mode="w", delete=False) as f:
            yaml.dump(profile_data, f)
            profile_path = f.name

        profile = load_profile(profile_path)
        assert profile["s3_endpoint"] == "minio.test.local"
        assert profile["s3_secret_name"] == "test-creds"
        assert profile["node_affinity"] == "none"
        # 'name' key should be stripped (not a ClusterConfig field)
        assert "name" not in profile

    @pytest.mark.timeout(5)
    def test_load_profile_unknown_name_raises(self):
        """load_profile() raises FileNotFoundError for unknown profile names."""
        with pytest.raises(FileNotFoundError, match="not found"):
            load_profile("nonexistent-cluster")

    @pytest.mark.timeout(5)
    def test_load_profile_from_user_dir(self, tmp_path, monkeypatch):
        """load_profile() finds profiles in the user config directory."""
        import hexbuild.k8s.workflows as wf_module
        user_profiles = tmp_path / "profiles"
        user_profiles.mkdir()
        (user_profiles / "my-cluster.yaml").write_text(
            "s3_endpoint: s3.my-org.internal\nrclone_remote: my-org\n"
        )
        monkeypatch.setattr(wf_module, "_USER_PROFILES_DIR", user_profiles)

        profile = load_profile("my-cluster")
        assert profile["s3_endpoint"] == "s3.my-org.internal"
        assert profile["rclone_remote"] == "my-org"

    @pytest.mark.timeout(5)
    def test_cluster_config_from_args_no_profile(self):
        """cluster_config_from_args with no profile uses ClusterConfig defaults."""
        cfg = cluster_config_from_args()
        assert cfg == ClusterConfig()

    @pytest.mark.timeout(5)
    def test_cluster_config_from_args_profile_only(self):
        """Profile values are applied when no CLI overrides are given."""
        with tempfile.NamedTemporaryFile(suffix=".yaml", mode="w", delete=False) as f:
            yaml.dump({"s3_endpoint": "minio.example.com", "rclone_remote": "example"}, f)
            path = f.name

        cfg = cluster_config_from_args(profile=path)
        assert cfg.s3_endpoint == "minio.example.com"
        assert cfg.rclone_remote == "example"
        # Fields not in profile stay at ClusterConfig defaults
        assert cfg.s3_secret_name == "aws"

    @pytest.mark.timeout(5)
    def test_cluster_config_from_args_cli_overrides_profile(self):
        """Explicit CLI flags (non-None) override profile values."""
        with tempfile.NamedTemporaryFile(suffix=".yaml", mode="w", delete=False) as f:
            yaml.dump({"s3_endpoint": "minio.example.com", "rclone_remote": "example"}, f)
            path = f.name

        cfg = cluster_config_from_args(
            profile=path,
            s3_endpoint="override.example.com",   # explicit — should win
            rclone_remote=None,                    # None — profile value wins
        )
        assert cfg.s3_endpoint == "override.example.com"
        assert cfg.rclone_remote == "example"

    @pytest.mark.timeout(5)
    def test_workflow_with_profile_flag(self):
        """generate_dataset_workflow respects the profile parameter."""
        with tempfile.NamedTemporaryFile(suffix=".yaml", mode="w", delete=False) as f:
            yaml.dump({
                "s3_endpoint": "minio.profile.local",
                "s3_secret_name": "profile-creds",
                "node_affinity": "none",
            }, f)
            profile_path = f.name

        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="profile-test",
                source_url=FIXTURE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                profile=profile_path,
            )
            job = yaml.safe_load(open(Path(tmpdir) / "profile-test-convert.yaml"))

        env = job["spec"]["template"]["spec"]["containers"][0]["env"]
        env_map = {e["name"]: e.get("value") or e.get("valueFrom") for e in env}
        assert env_map["AWS_S3_ENDPOINT"] == "minio.profile.local"
        assert env_map["AWS_ACCESS_KEY_ID"]["secretKeyRef"]["name"] == "profile-creds"
        assert "affinity" not in job["spec"]["template"]["spec"]

    @pytest.mark.timeout(5)
    def test_workflow_cli_flag_overrides_profile(self):
        """An explicit CLI flag beats a profile value for the same field."""
        with tempfile.NamedTemporaryFile(suffix=".yaml", mode="w", delete=False) as f:
            yaml.dump({"s3_endpoint": "minio.profile.local"}, f)
            profile_path = f.name

        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="override-test",
                source_url=FIXTURE_URL,
                bucket="test-bucket",
                output_dir=tmpdir,
                profile=profile_path,
                s3_endpoint="explicit.override.io",   # should win over profile
            )
            job = yaml.safe_load(open(Path(tmpdir) / "override-test-convert.yaml"))

        env = job["spec"]["template"]["spec"]["containers"][0]["env"]
        env_map = {e["name"]: e.get("value") for e in env if "value" in e}
        assert env_map["AWS_S3_ENDPOINT"] == "explicit.override.io"

    @pytest.mark.timeout(5)
    def test_builtin_nrp_profile_matches_defaults(self):
        """Loading the 'nrp' profile produces the same config as bare ClusterConfig()."""
        cfg_default = ClusterConfig()
        cfg_nrp = cluster_config_from_args(profile="nrp")
        assert cfg_nrp == cfg_default


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


class TestTrimStringsWiring:
    """Issue #180: --trim-strings reaches the generated convert job command."""

    def test_convert_job_includes_trim_flag(self, monkeypatch):
        import hexbuild.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="trim-ds",
                source_url="https://example.com/wdpa.gdb",
                bucket="test-bucket",
                output_dir=tmpdir,
                h3_resolution=10,           # skip network geometry detection
                trim_strings=True,
            )
            convert_yaml = yaml.safe_load(open(Path(tmpdir) / "trim-ds-convert.yaml"))
            cmd = str(convert_yaml["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "--trim-strings" in cmd

    def test_convert_job_omits_flag_by_default(self, monkeypatch):
        import hexbuild.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="notrim-ds",
                source_url="https://example.com/wdpa.gdb",
                bucket="test-bucket",
                output_dir=tmpdir,
                h3_resolution=10,
            )
            convert_yaml = yaml.safe_load(open(Path(tmpdir) / "notrim-ds-convert.yaml"))
            cmd = str(convert_yaml["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "--trim-strings" not in cmd


class TestStepManifestNamespace:
    """
    Every generated step manifest carries metadata.namespace (issue #190).

    The docs sanction applying a step manifest on its own for step-by-step
    control, and the orchestrator passes `-n <namespace>`. A manifest without
    the field targets kubectl's default namespace instead, which fails with an
    RBAC error naming "default" rather than the missing field — or, on a
    permissive cluster, silently runs the job in the wrong namespace.
    """

    NAMESPACE = "geo-workflows"

    def _manifest_namespaces(self, tmpdir):
        found = {}
        for path in sorted(Path(tmpdir).glob("*.yaml")):
            # workflow-rbac.yaml holds several documents.
            for doc in yaml.safe_load_all(open(path)):
                if doc and doc.get("kind") == "Job":
                    found[path.name] = doc["metadata"].get("namespace")
        return found

    @pytest.mark.timeout(10)
    def test_raster_step_manifests_are_namespaced(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="ns-raster",
                source_urls=["https://example.com/a.tif", "https://example.com/b.tif"],
                bucket="test-bucket",
                namespace=self.NAMESPACE,
                output_dir=tmpdir,
            )
            found = self._manifest_namespaces(tmpdir)
            expected = {
                "ns-raster-setup-bucket.yaml",
                "ns-raster-preprocess-cog.yaml",
                "ns-raster-hex.yaml",
                "ns-raster-render.yaml",     # #340
                "ns-raster-checksums.yaml",  # #340
                "workflow.yaml",   # the orchestrator, which already had it
            }
            assert set(found) == expected, found
            assert all(ns == self.NAMESPACE for ns in found.values()), found

    @pytest.mark.timeout(10)
    def test_vector_step_manifests_are_namespaced(self, monkeypatch):
        """The gap was filed against raster, but the vector jobs had it too."""
        import hexbuild.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="ns-vector",
                source_url="https://example.com/wdpa.gdb",
                bucket="test-bucket",
                namespace=self.NAMESPACE,
                output_dir=tmpdir,
                h3_resolution=10,
            )
            found = self._manifest_namespaces(tmpdir)
            expected = {
                "ns-vector-setup-bucket.yaml",
                "ns-vector-convert.yaml",
                "ns-vector-plan.yaml",     # the #124 chunk plan
                "ns-vector-pmtiles.yaml",
                "ns-vector-hex.yaml",
                "ns-vector-repartition.yaml",
                "ns-vector-repartition-parts.yaml",   # #442
                "ns-vector-repartition-join.yaml",
                "ns-vector-repartition-finish.yaml",
                "ns-vector-checksums.yaml",  # #340
                "workflow.yaml",   # the orchestrator, which already had it
            }
            assert set(found) == expected, found
            assert all(ns == self.NAMESPACE for ns in found.values()), found


class TestRasterHierarchicalDatasetPaths:
    """
    A hierarchical --dataset keeps its shape in S3 paths (issue #189).

    k8s object names must flatten 'a/b' to 'a-b', but the S3 path wants the
    original, as the vector generator already does via s3_dataset.
    """

    DATASET = "seafloor-carbon-flux/avg"

    def _hex_command(self, tmpdir):
        job = yaml.safe_load(open(Path(tmpdir) / "seafloor-carbon-flux-avg-hex.yaml"))
        return job["spec"]["template"]["spec"]["containers"][0]["command"][2]

    @pytest.mark.timeout(5)
    def test_hex_output_keeps_the_dataset_prefix(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name=self.DATASET,
                source_urls="https://example.com/x-cog.tif",
                bucket="public-high-seas",
                output_dir=tmpdir,
            )
            cmd = self._hex_command(tmpdir)
            assert "--output-parquet s3://public-high-seas/seafloor-carbon-flux/avg/hex/" in cmd
            assert "seafloor-carbon-flux-avg/hex/" not in cmd

    @pytest.mark.timeout(5)
    def test_k8s_object_names_still_flatten(self):
        """The S3 fix must not leak a '/' into a Kubernetes resource name."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name=self.DATASET,
                source_urls="https://example.com/x-cog.tif",
                bucket="public-high-seas",
                output_dir=tmpdir,
            )
            job = yaml.safe_load(open(Path(tmpdir) / "seafloor-carbon-flux-avg-hex.yaml"))
            assert job["metadata"]["name"] == "seafloor-carbon-flux-avg-hex"

    @pytest.mark.timeout(10)
    def test_preprocess_cog_lands_beside_the_dataset(self):
        """The COG mirrors the vector convention: '{dataset}-cog.tif'."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name=self.DATASET,
                source_urls=["https://example.com/a.tif", "https://example.com/b.tif"],
                bucket="public-high-seas",
                output_dir=tmpdir,
            )
            job = yaml.safe_load(
                open(Path(tmpdir) / "seafloor-carbon-flux-avg-preprocess-cog.yaml")
            )
            cmd = str(job["spec"]["template"]["spec"]["containers"][0]["command"])
            assert "s3://public-high-seas/seafloor-carbon-flux/avg-cog.tif" in cmd

    @pytest.mark.timeout(5)
    def test_flat_dataset_paths_are_unchanged(self):
        """A flat name has no hierarchy to preserve; its paths must not move."""
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="flat-raster",
                source_urls="https://example.com/x-cog.tif",
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            job = yaml.safe_load(open(Path(tmpdir) / "flat-raster-hex.yaml"))
            cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "--output-parquet s3://test-bucket/flat-raster/hex/" in cmd


class TestH0Subset:
    """
    --h0-subset right-sizes the hex fan-out (issue #191).

    Without it every raster starts 122 pods, one per h0 base cell, so a CONUS
    source runs 116 pods that localize a multi-GB COG, find no overlap and exit.
    """

    CONUS = [12, 14, 20, 50, 71, 78]

    def _hex_job(self, tmpdir, **kwargs):
        generate_raster_workflow(
            dataset_name="h0-demo",
            source_urls="https://example.com/x-cog.tif",
            bucket="test-bucket",
            output_dir=tmpdir,
            **kwargs,
        )
        return yaml.safe_load(open(Path(tmpdir) / "h0-demo-hex.yaml"))

    @pytest.mark.timeout(5)
    def test_default_still_covers_every_base_cell(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._hex_job(tmpdir)
            assert job["spec"]["completions"] == 122
            cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "--h0-index ${JOB_COMPLETION_INDEX}" in cmd
            assert "H0S=(" not in cmd

    @pytest.mark.timeout(5)
    def test_subset_sets_completions_and_index_mapping(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._hex_job(tmpdir, h0_subset=self.CONUS)
            assert job["spec"]["completions"] == 6
            cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "H0S=(12 14 20 50 71 78)" in cmd
            assert "H0=${H0S[$JOB_COMPLETION_INDEX]}" in cmd
            assert "--h0-index ${H0}" in cmd

    @pytest.mark.timeout(5)
    def test_parallelism_does_not_exceed_completions(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._hex_job(tmpdir, h0_subset=self.CONUS, max_parallelism=61)
            assert job["spec"]["parallelism"] == 6

    @pytest.mark.timeout(5)
    def test_subset_is_sorted_and_deduplicated(self):
        """The emitted list must be stable so an index maps to the same cell."""
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._hex_job(tmpdir, h0_subset=[50, 12, 50, 14])
            cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "H0S=(12 14 50)" in cmd
            assert job["spec"]["completions"] == 3

    @pytest.mark.timeout(5)
    def test_full_subset_collapses_to_the_default_fan_out(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._hex_job(tmpdir, h0_subset=list(range(122)))
            assert job["spec"]["completions"] == 122
            cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "H0S=(" not in cmd

    @pytest.mark.timeout(5)
    def test_out_of_range_cell_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="0-121"):
                self._hex_job(tmpdir, h0_subset=[12, 122])

    @pytest.mark.timeout(5)
    def test_empty_subset_is_rejected(self):
        """Silently falling back to 122 would hide a mis-parsed flag."""
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="empty"):
                self._hex_job(tmpdir, h0_subset=[])

    @pytest.mark.timeout(5)
    def test_the_range_check_does_not_imply_base_cells_were_validated(self):
        """
        The range check cannot tell a position from an H3 base cell number —
        both run 0-121, so every base-cell list passes it. Its old wording
        ("There are 122 H3 base cells, so each must be in 0-121") therefore
        described the accepted range in exactly the terms that make a
        base-cell list feel checked (#218). The wording is the only thing
        carrying that burden, so it is pinned.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError) as err:
                self._hex_job(tmpdir, h0_subset=[12, 122])
            message = str(err.value)
            assert "position" in message.lower()
            assert "--h0-cells" in message, (
                "the error must point at the flag that takes base cell numbers"
            )

    @pytest.mark.timeout(5)
    def test_the_empty_subset_error_names_both_numberings(self):
        """The other message a mis-specified subset is likely to reach."""
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError) as err:
                self._hex_job(tmpdir, h0_subset=[])
            assert "--h0-cells" in str(err.value)

    @pytest.mark.timeout(5)
    def test_index_mapping_resolves_the_right_cell_in_bash(self):
        """The emitted preamble is bash — run it rather than trust the string."""
        import subprocess
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._hex_job(tmpdir, h0_subset=self.CONUS)
            script = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            script = script.replace("hexbuild raster", "echo RAN:")
            run = subprocess.run(
                ["bash", "-c", script],
                capture_output=True, text=True,
                env={"PATH": "/usr/bin:/bin", "JOB_COMPLETION_INDEX": "3"},
            )
            assert run.returncode == 0, run.stderr
            assert "--h0-index 50" in run.stdout

    @pytest.mark.timeout(5)
    def test_the_manifest_does_not_call_positions_base_cells(self):
        """
        The generated comment said "h0 base cells" for a list of positions
        (issue #213). Two sessions read that comment and a peer's measured
        base cells as the same thing, and both were right about different
        things — the list is the manifest's only explanation of itself, so
        the wrong word in it is a correctness hazard, not a wording nit.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._hex_job(tmpdir, h0_subset=self.CONUS)
            cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            preamble = cmd.split("H0S=(")[0].lower()
            assert "position" in preamble, preamble
            # Naming positions is not enough on its own: the old comment's
            # reader had no reason to suspect a second numbering existed, so
            # the comment has to deny the one they will otherwise assume.
            assert "not h3 base cell numbers" in preamble, preamble

    @pytest.mark.timeout(5)
    def test_index_past_the_end_fails_loudly(self):
        """An out-of-range index must not silently process cell 0 of the list."""
        import subprocess
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._hex_job(tmpdir, h0_subset=self.CONUS)
            script = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            script = script.replace("hexbuild raster", "echo RAN:")
            for index in ("9", ""):
                run = subprocess.run(
                    ["bash", "-c", script],
                    capture_output=True, text=True,
                    env={"PATH": "/usr/bin:/bin", "JOB_COMPLETION_INDEX": index},
                )
                assert run.returncode == 1, f"index {index!r}: {run.stdout}"
                assert "No h0 cell for completion index" in run.stderr
                assert "RAN:" not in run.stdout


class TestCsvAndCountFlagsReachTheConvertStep:
    """
    A CSV point source needs its lat/lon columns named on `workflow` (issue
    #188), and the convert step can be gated on an expected count (issue #186).

    Without the former a CSV source could not be a --source-url for a generated
    pipeline at all; it had to be pre-converted in a separate job.
    """

    def _convert_command(self, tmpdir, monkeypatch, **kwargs):
        import hexbuild.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        generate_dataset_workflow(
            dataset_name="ics209",
            source_url="https://example.com/incidents.csv",
            bucket="public-fire",
            output_dir=tmpdir,
            h3_resolution=10,
            **kwargs,
        )
        job = yaml.safe_load(open(Path(tmpdir) / "ics209-convert.yaml"))
        return job["spec"]["template"]["spec"]["containers"][0]["command"][2]

    @pytest.mark.timeout(10)
    def test_latlon_columns_are_passed_through(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            cmd = self._convert_command(
                tmpdir, monkeypatch,
                lat_column="POO_LATITUDE", lon_column="POO_LONGITUDE",
            )
            assert "--lat-column POO_LATITUDE" in cmd
            assert "--lon-column POO_LONGITUDE" in cmd

    @pytest.mark.timeout(10)
    def test_expect_features_is_passed_through(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            cmd = self._convert_command(tmpdir, monkeypatch, expect_features=127133)
            assert "--expect-features 127133" in cmd

    @pytest.mark.timeout(10)
    def test_flags_are_absent_by_default(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            cmd = self._convert_command(tmpdir, monkeypatch)
            for flag in ("--lat-column", "--lon-column", "--expect-features"):
                assert flag not in cmd


class TestHexWorkerSizing:
    """
    The hex pod's worker count is pinned in the manifest (issue #195).

    Left unset, `hexbuild raster` sizes its pool from the cgroup CPU quota
    and falls back to the node's core count when that is unreadable — so one
    manifest produced 48 workers on one node and 64 on another, on a pod that
    requested 4 CPUs, and peak RSS followed. Emitting CNG_HEX_WORKERS and
    CNG_HEX_CHUNK_SIZE makes the pod's memory profile a property of the
    manifest, and makes a tuned value survive regeneration.
    """

    def _hex_container(self, tmpdir, monkeypatch, **kwargs):
        import hexbuild.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
        generate_raster_workflow(
            dataset_name="hexdemo",
            source_urls="https://example.com/x.tif",
            bucket="test-bucket",
            output_dir=tmpdir,
            **kwargs,
        )
        job = yaml.safe_load(open(Path(tmpdir) / "hexdemo-hex.yaml"))
        return job["spec"]["template"]["spec"]["containers"][0]

    @staticmethod
    def _env(container, name):
        for entry in container["env"]:
            if entry["name"] == name:
                return entry["value"]
        return None

    @pytest.mark.timeout(5)
    def test_defaults_are_pinned_not_inherited(self, monkeypatch):
        """Even an untuned manifest states both halves of the peak-RSS product."""
        with tempfile.TemporaryDirectory() as tmpdir:
            c = self._hex_container(tmpdir, monkeypatch)
            # One worker per requested CPU — not the 48/64 the runtime inferred.
            assert self._env(c, "CNG_HEX_WORKERS") == "4"
            assert self._env(c, "CNG_HEX_CHUNK_SIZE") == "100000"
            assert c["resources"]["requests"]["cpu"] == "4"

    @pytest.mark.timeout(5)
    def test_duckdb_is_bounded_by_the_pod_not_the_host(self, monkeypatch):
        """
        The hex step's own DuckDB writes the partition by scanning the parts
        its workers produced. Unset, DuckDB sizes its buffer manager from the
        *host's* RAM — inside a pod that is neither the pod's limit nor
        anything the manifest asked for, so the scan grows with the chunk's
        cell count until the cgroup kills it (issue #173).

        85% rather than 100% because memory_limit bounds the buffer manager,
        not the process: a limit equal to the cgroup's trades a spill for an
        OOMKill (issue #217). And in DuckDB's spelling, since `16Gi` is a
        parser error there.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            c = self._hex_container(tmpdir, monkeypatch, hex_memory="16Gi")
            limit = self._env(c, "DUCKDB_MEMORY_LIMIT")
            assert limit is not None, "hex pods must bound their DuckDB"
            assert limit.endswith("GiB"), f"k8s spelling leaked through: {limit}"
            assert limit == "13GiB", limit
            assert c["resources"]["limits"]["memory"] == "16Gi"

    @pytest.mark.timeout(5)
    def test_gdal_cache_is_bounded_per_worker(self, monkeypatch):
        """
        GDAL's block cache is per process and defaults to 5% of the *host's*
        RAM — 12.6 GiB each on a 251 GiB node, in every worker the pod runs.
        The preprocess-cog step has always bounded it; the hex step, which is
        the one that runs many processes, never did (issue #173).
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            c = self._hex_container(tmpdir, monkeypatch)
            assert self._env(c, "GDAL_CACHEMAX") == "512"

    @pytest.mark.timeout(5)
    def test_explicit_workers_override_the_cpu_default(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            c = self._hex_container(tmpdir, monkeypatch, hex_workers=8)
            assert self._env(c, "CNG_HEX_WORKERS") == "8"
            assert c["resources"]["requests"]["cpu"] == "4"

    @pytest.mark.timeout(5)
    def test_hex_cpu_sets_the_request_and_the_worker_default(self, monkeypatch):
        """The #590 hand-rolled shape — cpu 8, 8 workers — is now generatable."""
        with tempfile.TemporaryDirectory() as tmpdir:
            c = self._hex_container(tmpdir, monkeypatch, hex_cpu="8")
            assert self._env(c, "CNG_HEX_WORKERS") == "8"
            assert c["resources"]["requests"]["cpu"] == "8"
            assert c["resources"]["limits"]["cpu"] == "8"

    @pytest.mark.timeout(5)
    def test_millicpu_request_floors_to_whole_workers(self, monkeypatch):
        """A fractional CPU request still has to yield at least one worker."""
        with tempfile.TemporaryDirectory() as tmpdir:
            c = self._hex_container(tmpdir, monkeypatch, hex_cpu="3500m")
            assert self._env(c, "CNG_HEX_WORKERS") == "3"
            assert c["resources"]["requests"]["cpu"] == "3500m"
        with tempfile.TemporaryDirectory() as tmpdir:
            c = self._hex_container(tmpdir, monkeypatch, hex_cpu="500m")
            assert self._env(c, "CNG_HEX_WORKERS") == "1"

    @pytest.mark.timeout(5)
    def test_chunk_size_is_emitted(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            c = self._hex_container(tmpdir, monkeypatch, hex_chunk_size=25000)
            assert self._env(c, "CNG_HEX_CHUNK_SIZE") == "25000"

    @pytest.mark.timeout(5)
    @pytest.mark.parametrize("kwargs", [
        {"hex_workers": 0},
        {"hex_workers": -1},
        {"hex_chunk_size": 0},
        {"hex_cpu": "0"},
        {"hex_cpu": "four"},
    ])
    def test_unusable_sizing_is_rejected_at_generation(self, monkeypatch, kwargs):
        """A knob that cannot produce a working pod fails before the YAML is written."""
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError):
                self._hex_container(tmpdir, monkeypatch, **kwargs)

    @pytest.mark.timeout(5)
    def test_rejection_leaves_no_partial_workflow(self, monkeypatch):
        """The check runs before the first manifest, not between two of them."""
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError):
                self._hex_container(tmpdir, monkeypatch, hex_workers=0)
            assert list(Path(tmpdir).iterdir()) == []

    @pytest.mark.timeout(10)
    def test_armada_conversion_preserves_the_worker_count(self, monkeypatch):
        """--backend armada must not drop the lever (issue #183 is about what it does drop)."""
        import hexbuild.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="hexdemo",
                source_urls="https://example.com/x.tif",
                bucket="test-bucket",
                output_dir=tmpdir,
                backend="armada",
                hex_workers=8,
                hex_chunk_size=25000,
            )
            text = (Path(tmpdir) / "armada-hexdemo-hex.yaml").read_text()
            assert "CNG_HEX_WORKERS" in text
            assert "CNG_HEX_CHUNK_SIZE" in text

    @pytest.mark.timeout(5)
    def test_vector_hex_job_does_not_advertise_the_knob(self, monkeypatch):
        """
        Only the raster hex step runs a worker pool.

        `hexbuild vector` never reads CNG_HEX_WORKERS, so emitting it on the
        vector hex job would be a knob that silently does nothing — the exact
        failure mode #195 exists to remove.
        """
        import hexbuild.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="vec",
                source_url="https://example.com/x.gpkg",
                bucket="test-bucket",
                output_dir=tmpdir,
            )
            job = yaml.safe_load(open(Path(tmpdir) / "vec-hex.yaml"))
            env = job["spec"]["template"]["spec"]["containers"][0]["env"]
            assert not [e for e in env if e["name"].startswith("CNG_HEX")]


class TestChunkResolutionGeneration:
    """
    raster-workflow emits sub-h0 chunking end to end (issue #173).

    The engine gained --chunk-resolution in #200 but nothing emitted it, so the
    memory win was unreachable from generated output — the same gap #195 closed
    for CNG_HEX_WORKERS. These tests cover the three things a generated
    sub-h0 build must get right: a fan-out that matches the chunk list exactly,
    a merge step that actually runs, and staging that keeps parts out of the
    published tree until it does.
    """

    H0 = 577199624117288959

    @pytest.fixture(autouse=True)
    def _offline(self, monkeypatch):
        """Chunk enumeration and COG detection without network."""
        import duckdb
        import hexbuild.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)

        def fake_enum(chunk_resolution, h0_subset=None, h0_grid_path=None, con=None):
            if h0_subset is not None and 0 not in h0_subset:
                return []
            if chunk_resolution == 0:
                return [(self.H0, self.H0, 0)]
            c = duckdb.connect()
            c.execute("INSTALL h3 FROM community; LOAD h3;")
            kids = [r[0] for r in c.execute(
                f"SELECT UNNEST(h3_cell_to_children({self.H0}, {chunk_resolution}))"
            ).fetchall()]
            return sorted(((int(k), self.H0, 0) for k in kids),
                          key=lambda r: (r[2], r[0]))

        monkeypatch.setattr(cog, "enumerate_chunk_cells", fake_enum)
        self._enum = fake_enum

    def _build(self, tmpdir, **kwargs):
        generate_raster_workflow(
            dataset_name="chunky",
            source_urls="https://example.com/x.tif",
            bucket="test-bucket",
            output_dir=tmpdir,
            h3_resolution=10,
            **kwargs,
        )
        return Path(tmpdir)

    def _load(self, path):
        with open(path) as f:
            return yaml.safe_load(f)

    @pytest.mark.timeout(60)
    def test_completions_match_the_chunk_list_exactly(self):
        """
        A fan-out narrower than the chunk list drops chunks with a clean exit.

        Generator and pod must agree, which is why both go through
        enumerate_chunk_cells rather than each counting for themselves.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=2)
            job = self._load(out / "chunky-hex.yaml")
            assert job["spec"]["completions"] == len(self._enum(2))
            assert job["spec"]["parallelism"] <= job["spec"]["completions"]

    @pytest.mark.timeout(60)
    def test_hex_command_carries_the_chunk_selector(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=2)
            cmd = self._load(out / "chunky-hex.yaml")["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "--chunk-resolution 2" in cmd
            assert "--chunk-index ${JOB_COMPLETION_INDEX}" in cmd
            assert "--h0-index" not in cmd

    @pytest.mark.timeout(60)
    def test_chunks_are_staged_outside_the_published_tree(self):
        """
        A reader globbing hex/ mid-build must never see half-merged parts.

        h0={cell}/data_0.parquet is a literal path in published STAC READMEs,
        so parts land in hex-chunks/ and only the merge writes hex/.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=2)
            cmd = self._load(out / "chunky-hex.yaml")["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "s3://test-bucket/chunky/hex-chunks/" in cmd
            assert "--output-parquet s3://test-bucket/chunky/hex/" not in cmd

            merge = self._load(out / "chunky-merge.yaml")
            mcmd = " ".join(merge["spec"]["template"]["spec"]["containers"][0]["command"][2].split())
            assert "--chunks-dir s3://test-bucket/chunky/hex-chunks" in mcmd
            assert "--output-dir s3://test-bucket/chunky/hex" in mcmd

    @pytest.mark.timeout(60)
    def test_merge_keeps_measured_use_with_the_build_shape(self):
        """The merge writes what the fan-out used, and the shape it is valid
        for, beside the dataset and outside hex/ (#369)."""
        import json
        import shlex
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=2, hex_workers=2)
            cmd = self._load(out / "chunky-merge.yaml")["spec"]["template"]["spec"]["containers"][0]["command"][2]
            argv = shlex.split(cmd.replace("\\\n", " "))
            assert argv[argv.index("--usage-out") + 1] == "s3://test-bucket/chunky.usage.json"
            shape = json.loads(argv[argv.index("--build-shape") + 1])
            assert shape["workflow"] == "raster"
            assert shape["h3_resolution"] == 10 and shape["chunk_resolution"] == 2
            assert shape["hex_resampling"] == "mean"
            assert shape["source"] == ["https://example.com/x.tif"]
            assert shape["hex_workers"] == 2

    @pytest.mark.timeout(60)
    def test_merge_reaches_the_orchestrator_and_the_configmap(self):
        """
        The orchestrator applies manifests from /yamls, i.e. from the ConfigMap.

        Emitting chunky-merge.yaml but leaving it out of the ConfigMap fails the
        build at the merge step, long after generation looked fine.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=2)
            cm = self._load(out / "configmap.yaml")
            assert "chunky-merge.yaml" in cm["data"]
            args = self._load(out / "workflow.yaml")["spec"]["template"]["spec"]["containers"][0]["args"][0]
            assert "chunky-merge.yaml" in args
            assert args.index("chunky-hex.yaml") < args.index("chunky-merge.yaml")

    @pytest.mark.timeout(60)
    def test_merge_is_told_how_many_chunks_to_expect(self):
        """
        The generator sized the fan-out, so it is the only place that knows.

        Without this the merge consolidates whatever survived a partly failed
        fan-out and publishes it as complete — and then deletes the chunks that
        would have shown which were missing.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=2)
            expected = self._load(out / "chunky-hex.yaml")["spec"]["completions"]
            mcmd = " ".join(
                self._load(out / "chunky-merge.yaml")["spec"]["template"]["spec"]
                ["containers"][0]["command"][2].split())
            assert f"--expect-chunks {expected}" in mcmd

    @pytest.mark.timeout(60)
    def _merge_env(self, out, name="DUCKDB_MEMORY_LIMIT"):
        env = self._load(out / "chunky-merge.yaml")["spec"]["template"]["spec"]["containers"][0]["env"]
        return next(e["value"] for e in env if e["name"] == name)

    @pytest.mark.timeout(60)
    def test_merge_memory_limit_is_spelled_the_way_duckdb_reads_it(self):
        """
        The merge pod's DUCKDB_MEMORY_LIMIT went straight to `SET memory_limit`,
        so a Kubernetes "16Gi" was a parser error that killed the merge on its
        first statement — after the whole fan-out had run (issue #217). DuckDB
        itself is the assertion; a string check would not have caught the
        original bug either, since "16Gi" looks entirely reasonable.
        """
        import duckdb

        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=2, merge_memory="16Gi")
            limit = self._merge_env(out)
            assert limit != "16Gi", "the k8s spelling must not reach DuckDB"
            duckdb.connect().execute(f"SET memory_limit='{limit}'")

    @pytest.mark.timeout(60)
    def test_merge_memory_limit_leaves_the_pod_headroom(self):
        """
        DuckDB's limit bounds its buffer manager, not the process, so setting it
        to the pod's whole allocation trades a parser error for an OOMKill. The
        repartition step has always taken 85%; the merge now matches it.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=2, merge_memory="16Gi")
            resources = self._load(out / "chunky-merge.yaml")["spec"]["template"]["spec"]["containers"][0]["resources"]
            assert resources["limits"]["memory"] == "16Gi", "pod size is unchanged"
            assert self._merge_env(out) == "13GiB"

    @pytest.mark.timeout(60)
    def test_no_merge_step_without_sub_chunking(self):
        """The default path gains nothing and must stay exactly as it was."""
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir)
            assert not (out / "chunky-merge.yaml").exists()
            cm = self._load(out / "configmap.yaml")
            assert "chunky-merge.yaml" not in cm["data"]
            cmd = self._load(out / "chunky-hex.yaml")["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "--h0-index" in cmd
            assert "--chunk-resolution" not in cmd
            assert "s3://test-bucket/chunky/hex/" in cmd

    @pytest.mark.timeout(60)
    def test_h0_subset_is_passed_through_for_sub_chunks(self):
        """The pod re-derives the chunk list, so it needs the same subset."""
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=1, h0_subset=[0])
            cmd = self._load(out / "chunky-hex.yaml")["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert '--h0-subset "0"' in cmd
            # The bash H0S index mapping belongs to the res-0 fan-out only.
            assert "H0S=(" not in cmd


class TestChunkResolutionBudget:
    """
    --max-hex-memory picks a chunk resolution from the #173 measurements.

    The model is deliberately simple — cells per chunk times a measured
    bytes-per-cell — because it only has to be right enough to pick a level, and
    a model nobody can check is worse than a rough one they can.
    """

    @pytest.mark.timeout(30)
    @pytest.mark.parametrize("chunk_res,measured_gib", [(0, 32.0), (1, 4.6), (2, 0.68)])
    def test_model_reproduces_the_measured_points(self, chunk_res, measured_gib):
        """The constant is only credible if it returns the numbers it came from."""
        from hexbuild.k8s.workflows import estimate_chunk_peak_bytes
        est_gib = estimate_chunk_peak_bytes(10, chunk_res) / 2 ** 30
        assert abs(est_gib - measured_gib) / measured_gib < 0.10, (
            f"model says {est_gib:.2f} GiB at chunk res {chunk_res}, "
            f"measurement in #173 says {measured_gib} GiB"
        )

    @pytest.mark.timeout(30)
    def test_picks_the_coarsest_resolution_that_fits(self):
        """
        Coarsest, not finest: every extra level multiplies the pod count ~7x.

        Picking the smallest chunk that fits would be defensible for memory
        alone and badly wrong for everything else — scheduling, image pulls, and
        the source reads each pod does.
        """
        from hexbuild.k8s.workflows import select_chunk_resolution, estimate_chunk_peak_bytes
        for budget, expected in [("32Gi", 0), ("8Gi", 1), ("1Gi", 2)]:
            chosen = select_chunk_resolution(10, budget)
            assert chosen == expected, f"{budget} chose res {chosen}, expected {expected}"
            if chosen > 0:
                # the next level coarser must genuinely not fit
                assert estimate_chunk_peak_bytes(10, chosen - 1) > _parse(budget)

    @pytest.mark.timeout(30)
    def test_impossible_budget_says_so(self):
        """Only a budget below one cell's cost is truly unsatisfiable."""
        from hexbuild.k8s.workflows import select_chunk_resolution
        with pytest.raises(ValueError, match="No chunk resolution fits"):
            select_chunk_resolution(10, "100")

    @pytest.mark.timeout(30)
    def test_a_tiny_budget_is_caught_by_the_fan_out_ceiling(self):
        """
        A budget the model can satisfy can still be a fan-out nobody wants.

        1Ki fits seven native cells per chunk, so the model happily chooses
        res 9 — tens of millions of pods, and a chunk list that hangs generation
        before a single manifest is written.
        """
        import tempfile as _tf
        from hexbuild.k8s.workflows import select_chunk_resolution
        assert select_chunk_resolution(10, "1Ki") >= 9
        with _tf.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="ceiling"):
                generate_raster_workflow(
                    dataset_name="huge",
                    source_urls="https://example.com/x.tif",
                    bucket="b", output_dir=tmpdir,
                    h3_resolution=10, max_hex_memory="1Ki",
                )

    @pytest.mark.timeout(30)
    def test_memory_quantities_parse(self):
        from hexbuild.k8s.workflows import _parse_memory_to_bytes as p
        assert p("32Gi") == 32 * 2 ** 30
        assert p("512Mi") == 512 * 2 ** 20
        assert p("1G") == 10 ** 9
        assert p("1000") == 1000

    @pytest.mark.timeout(30)
    def test_chunk_finer_than_target_is_rejected(self):
        from hexbuild.k8s.workflows import estimate_chunk_peak_bytes
        with pytest.raises(ValueError, match="finer than"):
            estimate_chunk_peak_bytes(8, 9)


def _parse(q):
    from hexbuild.k8s.workflows import _parse_memory_to_bytes
    return _parse_memory_to_bytes(q)


class TestChunkBackendRouting:
    """
    Fine chunking is what makes an external queue necessary (#173 lever D, #39).

    An indexed Job of thousands of completions is past the namespace pod
    guideline, which is the same problem #183's finding 1 describes from the
    scheduler side.
    """

    H0 = 577199624117288959

    @pytest.fixture(autouse=True)
    def _offline(self, monkeypatch):
        import duckdb
        import hexbuild.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)

        def fake_enum(chunk_resolution, h0_subset=None, h0_grid_path=None, con=None):
            if chunk_resolution == 0:
                return [(self.H0, self.H0, 0)]
            c = duckdb.connect()
            c.execute("INSTALL h3 FROM community; LOAD h3;")
            kids = [r[0] for r in c.execute(
                f"SELECT UNNEST(h3_cell_to_children({self.H0}, {chunk_resolution}))"
            ).fetchall()]
            return sorted(((int(k), self.H0, 0) for k in kids),
                          key=lambda r: (r[2], r[0]))
        monkeypatch.setattr(cog, "enumerate_chunk_cells", fake_enum)

    def _build(self, tmpdir, **kwargs):
        generate_raster_workflow(
            dataset_name="routed",
            source_urls="https://example.com/x.tif",
            bucket="test-bucket",
            output_dir=tmpdir,
            h3_resolution=10,
            **kwargs,
        )
        return Path(tmpdir)

    @pytest.mark.timeout(60)
    def test_auto_stays_on_k8s_below_the_guideline(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=2, backend="auto")  # 49 chunks
            assert (out / "workflow.yaml").exists()
            assert not list(out.glob("armada-*.yaml"))

    @pytest.mark.timeout(120)
    def test_auto_routes_to_armada_above_the_guideline(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=3, backend="auto")  # 343 chunks
            assert list(out.glob("armada-*.yaml")), "343 chunks should route to Armada"
            assert (out / "armada-routed-merge.yaml").exists(), "merge must convert too"

    @pytest.mark.timeout(120)
    def test_explicit_k8s_is_warned_not_overridden(self, capsys):
        """
        An explicit backend is the operator's call; say the cost, do not override.

        Silently switching what someone asked for is the same class of surprise
        the rest of this work exists to remove.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, chunk_resolution=3, backend="k8s")
            assert not list(out.glob("armada-*.yaml"))
            printed = capsys.readouterr().out
            assert "343 hex completions exceeds" in printed
            assert "--backend armada" in printed

    @pytest.mark.timeout(60)
    def test_budget_and_explicit_resolution_are_mutually_exclusive(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="both given"):
                self._build(tmpdir, chunk_resolution=2, max_hex_memory="8Gi")

    @pytest.mark.timeout(60)
    def test_chunk_finer_than_target_resolution_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="finer than"):
                self._build(tmpdir, chunk_resolution=11)


class TestHexFanOutSchedulingSafety:
    """
    A long hex fan-out must not be lowest-priority and must not be retry-less
    (issue #201).

    Two separate defects that happened to land on the same job. `opportunistic`
    is NRP's lowest priority (-2000000000) and preemption exposure scales with
    runtime, so it was applied to exactly the pods least able to absorb it —
    multi-hour, un-checkpointed, restarting from zero. And `backoffLimit: 0` is
    a *job-wide* budget: one failure anywhere killed the whole fan-out.
    """

    @pytest.fixture(autouse=True)
    def _offline(self, monkeypatch):
        import hexbuild.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)

    def _raster_hex(self, tmpdir, **kwargs):
        generate_raster_workflow(
            dataset_name="sched", source_urls="https://example.com/x.tif",
            bucket="test-bucket", output_dir=tmpdir, **kwargs)
        with open(Path(tmpdir) / "sched-hex.yaml") as f:
            return yaml.safe_load(f)

    def _vector_hex(self, tmpdir, monkeypatch, **kwargs):
        import hexbuild.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        generate_dataset_workflow(
            dataset_name="vsched", source_url="https://example.com/x.gpkg",
            bucket="test-bucket", output_dir=tmpdir, **kwargs)
        with open(Path(tmpdir) / "vsched-hex.yaml") as f:
            return yaml.safe_load(f)

    @pytest.mark.timeout(60)
    def test_hex_pods_are_not_lowest_priority_by_default(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            pod = self._raster_hex(tmpdir)["spec"]["template"]["spec"]
            assert "priorityClassName" not in pod, (
                "hex pods must default to default priority; opportunistic is "
                "NRP's lowest and preemption exposure scales with runtime"
            )

    @pytest.mark.timeout(60)
    def test_nrp_profile_does_not_reimpose_opportunistic(self):
        """
        The profile is where the measured build got its priority from.

        Fixing the dataclass default but leaving the profile would fix nothing
        for anyone actually passing --profile nrp.
        """
        from hexbuild.k8s import load_profile
        assert not load_profile("nrp").get("priority_class")

    @pytest.mark.timeout(60)
    def test_opportunistic_is_still_reachable(self):
        """It remains right for genuinely interruptible work, and for quota."""
        with tempfile.TemporaryDirectory() as tmpdir:
            pod = self._raster_hex(tmpdir, priority_class="opportunistic")["spec"]["template"]["spec"]
            assert pod["priorityClassName"] == "opportunistic"

    @pytest.mark.timeout(60)
    def test_fan_out_has_a_per_index_retry_budget(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            spec = self._raster_hex(tmpdir)["spec"]
            assert spec["backoffLimitPerIndex"] == 2
            assert spec["maxFailedIndexes"] == 1
            assert "backoffLimit" not in spec, (
                "a job-wide backoffLimit alongside a per-index budget is ignored "
                "by Kubernetes and misleads anyone reading the manifest"
            )

    @pytest.mark.timeout(60)
    def test_vector_fan_out_gets_the_same_treatment(self, monkeypatch):
        """
        Filed against raster-workflow; the vector generator had it too.

        Same shape, same fix — as with metadata.namespace in #190.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            spec = self._vector_hex(tmpdir, monkeypatch)["spec"]
            assert spec["backoffLimitPerIndex"] == 2
            assert spec["maxFailedIndexes"] == 1
            assert "backoffLimit" not in spec
            assert "priorityClassName" not in spec["template"]["spec"]

    @pytest.mark.timeout(60)
    def test_preemption_is_still_ignored_by_the_pod_failure_policy(self):
        """
        The half of #201 that was already handled must survive the fix.

        A preempted or drained pod sets DisruptionTarget; ignoring it means the
        index retries without spending its budget. Dropping that while adding
        retries would trade one gap for another.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            rules = self._raster_hex(tmpdir)["spec"]["podFailurePolicy"]["rules"]
            assert any(
                r["action"] == "Ignore"
                and any(c["type"] == "DisruptionTarget" for c in r["onPodConditions"])
                for r in rules
            )

    @pytest.mark.timeout(60)
    def test_failure_policies_state_the_api_default(self):
        """Without `status`, a second `kubectl apply` of the same Job sends a
        patch, which the orchestrator may not do, so it cannot restart (#446)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            self._raster_hex(tmpdir)
            generate_dataset_workflow(
                dataset_name="ds", source_url="https://example.com/v.parquet",
                bucket="b", output_dir=tmpdir, pmtiles_chunks=4)
            seen = set()
            for path in Path(tmpdir).glob("*.yaml"):
                for doc in yaml.safe_load_all(open(path)):
                    policy = ((doc or {}).get("spec") or {}).get("podFailurePolicy")
                    for rule in (policy or {}).get("rules", []):
                        seen.add(path.name)
                        for cond in rule["onPodConditions"]:
                            assert cond["status"] == "True", path.name
            assert {"ds-hex.yaml", "ds-pmtiles-parts.yaml", "ds-repartition-parts.yaml"} < seen
            assert len(seen) > 3  # and the raster hex

    @pytest.mark.timeout(60)
    @pytest.mark.parametrize("build", ["vector", "vector-chunked", "raster", "raster-years", "sync"])
    def test_every_step_ignores_preemption(self, build, monkeypatch):
        """A single-pod step failed after one or two preemptions (#449)."""
        import hexbuild.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: False)
        with tempfile.TemporaryDirectory() as tmpdir:
            if build.startswith("vector"):
                generate_dataset_workflow(
                    dataset_name="ds", source_url="https://example.com/v.parquet",
                    bucket="b", output_dir=tmpdir,
                    pmtiles_chunks=4 if build == "vector-chunked" else None)
            elif build == "sync":
                from hexbuild.k8s.workflows import generate_sync_job
                generate_sync_job("ds", "nrp:a/b", "aws:c/d", output_file=f"{tmpdir}/ds.yaml")
            else:
                years = {"years": [2001, 2002]} if build == "raster-years" else {}
                generate_raster_workflow(
                    dataset_name="ds",
                    source_urls="https://example.com/{year}.tif" if years else "https://example.com/x.tif",
                    bucket="b", output_dir=tmpdir, chunk_resolution=1, **years)
            seen = set()
            for path in Path(tmpdir).glob("*.yaml"):
                for doc in yaml.safe_load_all(open(path)):
                    if (doc or {}).get("kind") != "Job" or path.name == "workflow.yaml":
                        continue
                    seen.add(path.name)
                    # A podFailurePolicy is only valid with Never.
                    assert doc["spec"]["template"]["spec"]["restartPolicy"] == "Never", path.name
                    rule, = doc["spec"]["podFailurePolicy"]["rules"]
                    assert rule == {"action": "Ignore", "onPodConditions": [
                        {"type": "DisruptionTarget", "status": "True"}]}, path.name
            assert len(seen) >= {"vector": 9, "vector-chunked": 11, "raster": 5,
                                 "raster-years": 5, "sync": 1}[build], seen

    @pytest.mark.timeout(60)
    @pytest.mark.parametrize("pmtiles_chunks", [None, 4])
    def test_duckdb_pods_know_their_cpu(self, pmtiles_chunks):
        """DuckDB takes its threads from CNG_POD_CPU, else from the node (#445)."""
        kwargs = {"pmtiles_chunks": pmtiles_chunks} if pmtiles_chunks else {}
        # setup-bucket and checksums run no DuckDB; convert opens its own
        # connections, which do not read the variable.
        exempt = ("setup-bucket", "checksums", "convert")
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="ds", source_url="https://example.com/v.parquet",
                bucket="b", output_dir=tmpdir, **kwargs)
            seen = 0
            for path in Path(tmpdir).glob("ds-*.yaml"):
                if path.stem[3:] in exempt:
                    continue
                c = yaml.safe_load(open(path))["spec"]["template"]["spec"]["containers"][0]
                env = {e["name"]: e.get("value") for e in c["env"]}
                assert env.get("CNG_POD_CPU") == c["resources"]["requests"]["cpu"], path.name
                seen += 1
            assert seen == (10 if pmtiles_chunks else 7)

    @pytest.mark.timeout(60)
    def test_merge_job_retries_rather_than_discarding_hours_of_hex(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="sched", source_urls="https://example.com/x.tif",
                bucket="test-bucket", output_dir=tmpdir, chunk_resolution=1)
            with open(Path(tmpdir) / "sched-merge.yaml") as f:
                spec = yaml.safe_load(f)["spec"]
            assert spec["backoffLimit"] >= 1

    @pytest.mark.timeout(60)
    def test_a_zero_tolerance_fan_out_is_rejected(self):
        """max_failed_indexes=0 would reinstate exactly what this replaces."""
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="backoffLimit: 0 behaviour"):
                self._raster_hex(tmpdir, max_failed_indexes=0)

    @pytest.mark.timeout(60)
    def test_retries_are_configurable(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            spec = self._raster_hex(tmpdir, hex_retries=5, max_failed_indexes=3)["spec"]
            assert spec["backoffLimitPerIndex"] == 5
            assert spec["maxFailedIndexes"] == 3


class TestNamespaceAndQueueConfig:
    """
    The namespace is configurable, and the Armada queue is separable from it.

    A submitted job set carries `queue` at the top and `namespace` on each job.
    NRP maps them one-to-one by convention, not by the format, and the generators
    used to hardwire `queue = namespace` with no way to say otherwise.
    """

    @pytest.fixture(autouse=True)
    def _offline(self, monkeypatch):
        import hexbuild.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)

    def _build(self, tmpdir, **kwargs):
        generate_raster_workflow(
            dataset_name="nsq", source_urls="https://example.com/x.tif",
            bucket="b", output_dir=tmpdir, **kwargs)
        return Path(tmpdir)

    def _armada(self, out):
        with open(out / "armada-nsq-hex.yaml") as f:
            return [d for d in yaml.safe_load_all(f) if d][0]

    @pytest.mark.timeout(60)
    def test_default_namespace_is_the_sites(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir)
            with open(out / "nsq-hex.yaml") as f:
                assert yaml.safe_load(f)["metadata"]["namespace"] == "geo-workflows"

    @pytest.mark.timeout(60)
    def test_namespace_is_still_overridable(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, namespace="biodiversity")
            with open(out / "nsq-hex.yaml") as f:
                assert yaml.safe_load(f)["metadata"]["namespace"] == "biodiversity"

    @pytest.mark.timeout(120)
    def test_queue_follows_the_namespace_by_default(self):
        """The NRP convention, and the only behaviour available before now."""
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, namespace="biodiversity", backend="armada")
            spec = self._armada(out)
            assert spec["queue"] == "biodiversity"
            assert spec["jobs"][0]["namespace"] == "biodiversity"

    @pytest.mark.timeout(120)
    def test_queue_can_differ_from_the_namespace(self):
        """
        Pods land in the namespace; the queue is only Armada's accounting.

        Keeping them independent matters because a site whose queue is not named
        after its namespace previously had no way to express that at all.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._build(tmpdir, namespace="biodiversity",
                              armada_queue="geo-workflows", backend="armada")
            spec = self._armada(out)
            assert spec["queue"] == "geo-workflows"
            assert spec["jobs"][0]["namespace"] == "biodiversity", (
                "the queue must not rewrite where the pods actually run"
            )

    @pytest.mark.timeout(60)
    def test_profile_supplies_the_namespace(self):
        from hexbuild.k8s import load_profile, cluster_config_from_args
        assert load_profile("nrp")["namespace"] == "geo-workflows"
        assert cluster_config_from_args(profile="nrp").namespace == "geo-workflows"
        assert cluster_config_from_args(namespace="other").namespace == "other"


class TestResourceNorms:
    """
    Generated pods stay inside the house limits: 50Gi ephemeral, 200 pods.

    `geo-workflows` enforces neither — it carries no cpu, memory or pod quota,
    only priority-class bans — but `biodiversity` caps pods at 200, and a build
    sized for the stricter namespace stays portable between them. Asserted on
    the emitted manifests rather than on the flag defaults, because what the
    cluster sees is the manifest.

    The pod limit binds on **parallelism, not completions**. A `pods: 200`
    ResourceQuota counts pods alive at one moment, and an indexed Job creates at
    most `parallelism` of them at a time, so a 842-completion fan-out at
    parallelism 61 never has more than ~61 pods in the namespace. Completions
    carry their own ~200 guideline for a different reason — etcd pressure on a
    single indexed Job — which `K8S_CHUNK_COUNT_GUIDELINE` and `--backend auto`
    handle, and which `TestChunkBackendRouting` covers.
    """

    EPHEMERAL_GI = 50
    MAX_PODS = 200

    @pytest.fixture(autouse=True)
    def _offline(self, monkeypatch):
        import hexbuild.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)

    @staticmethod
    def _gi(quantity):
        from hexbuild.k8s.workflows import _parse_memory_to_bytes
        return _parse_memory_to_bytes(quantity) / 2 ** 30

    def _manifests(self, tmpdir):
        for path in sorted(Path(tmpdir).glob("*.yaml")):
            if path.name in ("configmap.yaml", "workflow.yaml", "workflow-rbac.yaml"):
                continue
            with open(path) as f:
                for doc in yaml.safe_load_all(f):
                    if doc and doc.get("kind") == "Job":
                        yield path.name, doc

    @pytest.mark.timeout(120)
    def test_raster_defaults_stay_within_the_house_limits(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(
                dataset_name="norms", source_urls="https://example.com/x.tif",
                bucket="b", output_dir=tmpdir, chunk_resolution=1)
            seen = 0
            for name, job in self._manifests(tmpdir):
                seen += 1
                for c in job["spec"]["template"]["spec"]["containers"]:
                    eph = c.get("resources", {}).get("requests", {}).get("ephemeral-storage")
                    if eph:
                        assert self._gi(eph) <= self.EPHEMERAL_GI, (
                            f"{name}: ephemeral-storage {eph} exceeds the "
                            f"{self.EPHEMERAL_GI}Gi house limit"
                        )
                n = job["spec"].get("parallelism")
                if isinstance(n, int):
                    assert n <= self.MAX_PODS, (
                        f"{name}: parallelism={n} would put more than "
                        f"{self.MAX_PODS} pods in the namespace at once"
                    )
            assert seen >= 2, "expected at least the setup-bucket and hex manifests"

    @pytest.mark.timeout(120)
    def test_vector_defaults_stay_within_the_house_limits(self, monkeypatch):
        import hexbuild.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="vnorms", source_url="https://example.com/x.gpkg",
                bucket="b", output_dir=tmpdir)
            for name, job in self._manifests(tmpdir):
                for c in job["spec"]["template"]["spec"]["containers"]:
                    eph = c.get("resources", {}).get("requests", {}).get("ephemeral-storage")
                    if eph:
                        assert self._gi(eph) <= self.EPHEMERAL_GI, f"{name}: {eph}"
                n = job["spec"].get("parallelism")
                if isinstance(n, int):
                    assert n <= self.MAX_PODS, f"{name}: parallelism={n}"

    @pytest.mark.timeout(60)
    def test_convert_asks_for_ephemeral_storage(self, monkeypatch):
        """Convert copies a remote .gdb to /tmp, so it must request disk (#373)."""
        import hexbuild.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="cstore", source_url="https://example.com/x.gdb",
                bucket="b", output_dir=tmpdir)
            job = yaml.safe_load(open(Path(tmpdir) / "cstore-convert.yaml"))
        res = job["spec"]["template"]["spec"]["containers"][0]["resources"]
        assert self._gi(res["requests"]["ephemeral-storage"]) == self.EPHEMERAL_GI
        assert res["limits"]["ephemeral-storage"] == res["requests"]["ephemeral-storage"]

    @pytest.mark.timeout(60)
    def test_the_k8s_chunk_guideline_matches_the_pod_limit(self):
        """
        The point past which --backend auto sends work to Armada is the pod cap.

        If they drift apart, auto either keeps a fan-out on k8s past what the
        namespace will hold, or sends work to a queue that did not need it.
        """
        from hexbuild.k8s.workflows import K8S_CHUNK_COUNT_GUIDELINE
        assert K8S_CHUNK_COUNT_GUIDELINE == self.MAX_PODS


class TestOrchestratorStopsOnFailedStep:
    """Issue #258: `kubectl wait --for=condition=complete` never returns for a
    Failed Job, so a dead step held the orchestrator for its whole timeout."""

    @staticmethod
    def _script(tmpdir):
        wf = yaml.safe_load((Path(tmpdir) / "workflow.yaml").read_text())
        return wf["spec"]["template"]["spec"]["containers"][0]["args"][0]

    def _check(self, script, steps, background=()):
        import re
        assert "condition=complete" not in script
        assert "wait_job() {" in script and '*" Failed "*)' in script
        # A planned hex Job is applied through `kubectl patch --local -f` (#124).
        applied = re.findall(r"kubectl (?:apply|patch --local|set env --local) -f /yamls/(\S+)\.yaml", script)
        waited = re.findall(r"^wait_job (\S+) ", script, flags=re.M)
        assert applied and set(waited) == set(applied) - set(background)
        for step in steps:
            assert any(step in w for w in waited), step

    @pytest.mark.timeout(10)
    def test_vector_orchestrator(self, mocker):
        mocker.patch('hexbuild.k8s.workflows._count_source_features',
                     return_value=5000)
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(dataset_name="vec-ds", source_urls="https://example.com/x.gdb",
                                      bucket="b", output_dir=tmpdir, h3_resolution=8)
            script = self._script(tmpdir)
        # The checksums step reads the PMTiles, so they are waited for (#340).
        self._check(script, ["setup-bucket", "convert", "plan", "hex", "repartition",
                             "pmtiles", "checksums"])
        assert "wait_job vec-ds-hex geo-workflows 172800" in script

    @pytest.mark.timeout(10)
    def test_raster_orchestrator(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_raster_workflow(dataset_name="ras-ds", source_urls="https://example.com/x.tif",
                                     bucket="b", output_dir=tmpdir)
            script = self._script(tmpdir)
        self._check(script, ["setup-bucket", "hex", "checksums"])


class TestRepartitionParts:
    """Issue #442: a hex too big for one repartition pod is divided among pods
    that each write whole h0 partitions. The pod count is known only at run
    time, so the orchestrator reads it from the repartition pod."""

    @staticmethod
    def _generate(tmpdir, mocker, **kwargs):
        mocker.patch('hexbuild.k8s.workflows._count_source_features', return_value=5000)
        generate_dataset_workflow(dataset_name="big/ds", source_urls="https://example.com/x.gdb",
                                  bucket="b", output_dir=tmpdir, h3_resolution=8, **kwargs)
        wf = yaml.safe_load((Path(tmpdir) / "workflow.yaml").read_text())
        return wf["spec"]["template"]["spec"]["containers"][0]["args"][0]

    @staticmethod
    def _job(tmpdir, step):
        return yaml.safe_load((Path(tmpdir) / f"big-ds-{step}.yaml").read_text())

    @staticmethod
    def _container(job):
        return job["spec"]["template"]["spec"]["containers"][0]

    @pytest.mark.timeout(10)
    def test_manifests(self, mocker):
        plan = "--plan s3://b/big/ds/_repartition_plan.parquet"
        with tempfile.TemporaryDirectory() as tmpdir:
            self._generate(tmpdir, mocker, max_parallelism=20)
            first, parts, join, finish = (self._job(tmpdir, f"repartition{s}")
                                          for s in ("", "-parts", "-join", "-finish"))
            configmap = yaml.safe_load((Path(tmpdir) / "configmap.yaml").read_text())
        for step in ("repartition", "repartition-parts", "repartition-join", "repartition-finish"):
            assert f"big-ds-{step}.yaml" in configmap["data"]

        # Applied by hand, the first job must do everything, so it must not
        # carry the switch.
        c = self._container(first)
        assert plan in c["command"][-1]
        assert "CNG_REPARTITION_POD_ROWS" not in str(first) and "--pod-rows" not in str(first)

        assert parts["metadata"]["name"] == "big-ds-repartition-parts"
        assert parts["spec"]["completionMode"] == "Indexed"
        assert parts["spec"]["completions"] == 122 and parts["spec"]["parallelism"] == 20
        assert parts["spec"]["podFailurePolicy"]["rules"][0]["action"] == "Ignore"
        p = self._container(parts)
        assert plan in p["command"][-1] and "--part ${JOB_COMPLETION_INDEX}" in p["command"][-1]
        # The ranges were planned for the first pod's memory, so the parts match it.
        assert p["resources"] == c["resources"]
        assert p["env"] == c["env"] and p["volumeMounts"] == c["volumeMounts"]

        # Short, repeatable units run at opportunistic on NRP (#395).
        assert parts["spec"]["template"]["spec"]["priorityClassName"] == "opportunistic"
        assert "priorityClassName" not in first["spec"]["template"]["spec"]

        # The join starts over when preempted, so it keeps default priority.
        assert "priorityClassName" not in join["spec"]["template"]["spec"]
        assert join["spec"]["completionMode"] == "Indexed"
        j = self._container(join)
        assert plan in j["command"][-1] and "--join ${JOB_COMPLETION_INDEX}" in j["command"][-1]
        assert "--divide" in c["command"][-1]
        assert "--divide" not in str(parts) + str(join) + str(finish)

        f = self._container(finish)
        assert plan in f["command"][-1] and "--finish" in f["command"][-1]
        assert "--usage-out s3://b/big/ds.usage.json" in f["command"][-1]
        assert {"name": "CNG_POD_CPU", "value": f["resources"]["requests"]["cpu"]} in f["env"]

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("kwargs", [{"repartition_pod_rows": 0}, {"backend": "armada"}])
    def test_one_pod_when_nothing_could_start_the_parts(self, mocker, kwargs):
        with tempfile.TemporaryDirectory() as tmpdir:
            self._generate(tmpdir, mocker)
            script = self._generate(tmpdir, mocker, **kwargs)
            # None left from the first generation, in either form.
            assert not list(Path(tmpdir).glob("*repartition-*"))
            assert "--plan s3" not in self._container(self._job(tmpdir, "repartition"))["command"][-1]
        assert "CNG_REPARTITION_POD_ROWS" not in script and "repartition-parts" not in script

    @pytest.mark.timeout(10)
    def test_parts_keep_a_requested_priority(self, mocker):
        with tempfile.TemporaryDirectory() as tmpdir:
            self._generate(tmpdir, mocker, priority_class="")
            spec = self._job(tmpdir, "repartition-parts")["spec"]["template"]["spec"]
        assert "priorityClassName" not in spec

    def test_cli_default_matches(self):
        import inspect
        from hexbuild import cli
        from hexbuild.k8s.workflows import DEFAULT_REPARTITION_POD_ROWS
        assert DEFAULT_REPARTITION_POD_ROWS == 100_000_000
        assert '"--repartition-pod-rows", type=int, default=100_000_000' in inspect.getsource(cli)

    def _orchestrate(self, tmpdir, script, message):
        """Run the orchestrator's repartition step against a stand-in kubectl
        that completes every job and reports *message*; return the calls."""
        import os
        import subprocess
        step = script[script.index('echo "Step 3: Repartitioning'):script.index('echo "Step 4:')]
        (Path(tmpdir) / "kubectl").write_text(
            '#!/bin/bash\n'
            'echo "$*" >> "$CALLS"\n'
            'case "$*" in\n'
            '  "get pods"*) echo "$MESSAGE" ;;\n'
            '  "apply"*"-f -") cat > /dev/null ;;\n'
            'esac\n')
        (Path(tmpdir) / "kubectl").chmod(0o755)
        calls = Path(tmpdir) / "calls"
        run = subprocess.run(
            ["bash", "-c", 'set -e\nwait_job() { echo "wait $1" >> "$CALLS"; }\n' + step],
            env={**os.environ, "PATH": f"{tmpdir}:{os.environ['PATH']}",
                 "CALLS": str(calls), "MESSAGE": message},
            capture_output=True, text=True)
        return run, calls.read_text()

    @pytest.mark.timeout(20)
    def test_orchestrator_follows_what_the_pod_reports(self, mocker):
        with tempfile.TemporaryDirectory() as tmpdir:
            script = self._generate(tmpdir, mocker, max_parallelism=5, repartition_pod_rows=7000)

            run, calls = self._orchestrate(tmpdir, script, "parts=0")
            assert run.returncode == 0, run.stderr
            assert "CNG_REPARTITION_POD_ROWS=7000" in calls
            assert "wait big-ds-repartition\n" in calls
            assert "-parts" not in calls and "-finish" not in calls

            (Path(tmpdir) / "calls").unlink()
            run, calls = self._orchestrate(tmpdir, script, "parts=12")
            assert run.returncode == 0, run.stderr
            assert '{"spec":{"completions":12,"parallelism":5}}' in calls
            waits = [c for c in calls.splitlines() if c.startswith("wait")]
            assert waits == ["wait big-ds-repartition", "wait big-ds-repartition-parts",
                             "wait big-ds-repartition-finish"]

            (Path(tmpdir) / "calls").unlink()
            run, calls = self._orchestrate(tmpdir, script, "parts=12 joins=2")
            assert run.returncode == 0, run.stderr
            assert '{"spec":{"completions":2,"parallelism":2}}' in calls
            waits = [c for c in calls.splitlines() if c.startswith("wait")]
            assert waits == ["wait big-ds-repartition", "wait big-ds-repartition-parts",
                             "wait big-ds-repartition-join", "wait big-ds-repartition-finish"]

            # An older image, or a pod already gone: no report, so no guess.
            (Path(tmpdir) / "calls").unlink()
            run, calls = self._orchestrate(tmpdir, script, "")
            assert run.returncode == 1 and "refusing to guess" in run.stdout


class TestConfigMapOwnedByOrchestrator:
    """Issue #390: the `<name>-yamls` ConfigMap had no owner, so nothing ever
    deleted it. The orchestrator now makes its own Job the owner, and the Job's
    TTL deletes both."""

    @staticmethod
    def _generate(kind, tmpdir, mocker):
        if kind == "vector":
            mocker.patch('hexbuild.k8s.workflows._count_source_features', return_value=5000)
            generate_dataset_workflow(dataset_name="own/ds", source_urls="https://example.com/x.gdb",
                                      bucket="b", output_dir=tmpdir, h3_resolution=8)
        else:
            generate_raster_workflow(dataset_name="own/ds", source_urls="https://example.com/x.tif",
                                     bucket="b", output_dir=tmpdir)
        wf = yaml.safe_load((Path(tmpdir) / "workflow.yaml").read_text())
        rbac = list(yaml.safe_load_all((Path(tmpdir) / "workflow-rbac.yaml").read_text()))
        return wf["spec"]["template"]["spec"]["containers"][0]["args"][0], rbac

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("kind", ["vector", "raster"])
    def test_orchestrator_owns_its_configmap_before_any_step(self, kind, mocker):
        with tempfile.TemporaryDirectory() as tmpdir:
            script, rbac = self._generate(kind, tmpdir, mocker)
        call = "own_configmap own-ds-yamls geo-workflows own-ds-workflow"
        assert call in script
        assert script.index(call) < script.index("kubectl apply -f /yamls/")
        # The ConfigMap goes with the Job, so only the helper's warning names a delete
        assert script.count("kubectl delete configmap") == 1
        role = next(d for d in rbac if d["kind"] == "Role")
        assert {"apiGroups": [""], "resources": ["configmaps"], "verbs": ["get", "patch"]} in role["rules"]

    @staticmethod
    def _run_helper(tmp_path, patch_exit):
        """Run own_configmap with a stub kubectl that logs its arguments."""
        import subprocess
        from hexbuild.k8s.workflows import _OWN_CONFIGMAP_SH
        log = tmp_path / "calls"
        stub = tmp_path / "kubectl"
        stub.write_text(
            "#!/bin/bash\n"
            f'printf "%s\\0" "$@" >> {log}; printf "\\n" >> {log}\n'
            'if [ "$1" = get ]; then echo -n 1234-uid; exit 0; fi\n'
            f"exit {patch_exit}\n")
        stub.chmod(0o755)
        out = subprocess.run(
            ["bash", "-c", "set -e\n" + _OWN_CONFIGMAP_SH + "\nown_configmap cm-yamls ns cm-workflow\necho after"],
            env={"PATH": f"{tmp_path}:/usr/bin:/bin"}, capture_output=True, text=True, check=True)
        calls = [c.strip("\0").split("\0") for c in log.read_text().splitlines() if c]
        return out.stdout, calls

    def test_helper_patches_the_owner_reference(self, tmp_path):
        import json
        stdout, calls = self._run_helper(tmp_path, 0)
        assert calls[0][:3] == ["get", "job", "cm-workflow"]
        patch = calls[1]
        assert patch[:3] == ["patch", "configmap", "cm-yamls"]
        body = json.loads(patch[patch.index("-p") + 1])
        assert body == {"metadata": {"ownerReferences": [
            {"apiVersion": "batch/v1", "kind": "Job", "name": "cm-workflow", "uid": "1234-uid"}]}}
        assert "now belongs to Job cm-workflow" in stdout and "after" in stdout

    def test_helper_warns_and_goes_on_without_permission(self, tmp_path):
        """A Role from before #390 cannot patch ConfigMaps; the build still runs."""
        stdout, _ = self._run_helper(tmp_path, 1)
        assert "WARNING" in stdout and "kubectl delete configmap cm-yamls -n ns" in stdout
        assert stdout.rstrip().endswith("after")


class TestShortUnitPriority:
    """Issue #395: on NRP's k8s backend, the hex Job of a raster build chunked
    below h0 runs short pods, which get `opportunistic` unless a priority class
    is given. Long h0-level pods keep default priority (#201), and so does
    every other cluster."""

    @staticmethod
    def _pods(tmpdir, monkeypatch, **kwargs):
        import hexbuild.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
        kwargs.setdefault("chunk_resolution", 1)
        generate_raster_workflow(dataset_name="ras", source_urls="https://e.com/x.tif",
                                 bucket="b", output_dir=tmpdir, h0_subset=[50], **kwargs)
        pods = {}
        for f in Path(tmpdir).glob("ras-*.yaml"):
            job = yaml.safe_load(f.read_text())
            pods[f.name[len("ras-"):-len(".yaml")]] = job["spec"]["template"]["spec"]
        return pods

    @staticmethod
    def _profile(tmpdir, **values):
        path = Path(tmpdir) / "other.yaml"
        path.write_text(yaml.safe_dump({"name": "other", **values}))
        return str(path)

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("profile", [None, "nrp"])
    def test_chunked_hex_is_opportunistic_on_nrp(self, monkeypatch, capsys, profile):
        with tempfile.TemporaryDirectory() as tmpdir:
            pods = self._pods(tmpdir, monkeypatch, profile=profile)
        assert pods["hex"]["priorityClassName"] == "opportunistic"
        # Opportunistic pods may use idle CPU on GPU nodes (#421).
        assert "affinity" not in pods["hex"]
        # Only the fan-out: the merge and checksums steps are single long pods
        for step in ("merge", "checksums", "setup-bucket"):
            assert "priorityClassName" not in pods[step], step
            assert "preferredDuringSchedulingIgnoredDuringExecution" in pods[step]["affinity"]["nodeAffinity"]
        assert "Hex priority: opportunistic" in capsys.readouterr().out

    @pytest.mark.timeout(10)
    def test_h0_level_hex_keeps_default_priority(self, monkeypatch):
        """The #201 case: h0-level pods run for hours."""
        with tempfile.TemporaryDirectory() as tmpdir:
            pods = self._pods(tmpdir, monkeypatch, chunk_resolution=0)
        assert "priorityClassName" not in pods["hex"]

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("given, expected", [("", None), ("standard", "standard")])
    def test_an_explicit_priority_class_wins(self, monkeypatch, given, expected):
        with tempfile.TemporaryDirectory() as tmpdir:
            pods = self._pods(tmpdir, monkeypatch, priority_class=given)
        assert pods["hex"].get("priorityClassName") == expected

    @pytest.mark.timeout(10)
    def test_a_profile_priority_class_wins(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            pods = self._pods(tmpdir, monkeypatch,
                              profile=self._profile(tmpdir, priority_class="standard"))
        assert pods["hex"]["priorityClassName"] == "standard"

    @pytest.mark.timeout(10)
    def test_another_profile_does_not_inherit_nrps_class(self, monkeypatch):
        """`opportunistic` exists only on NRP; elsewhere a pod naming it fails admission."""
        with tempfile.TemporaryDirectory() as tmpdir:
            pods = self._pods(tmpdir, monkeypatch,
                              profile=self._profile(tmpdir, namespace="cirrus-ns", node_affinity="none"))
        assert "priorityClassName" not in pods["hex"]

    @pytest.mark.timeout(10)
    def test_a_profile_can_name_its_own_short_unit_class(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            pods = self._pods(tmpdir, monkeypatch,
                              profile=self._profile(tmpdir, short_unit_priority_class="low"))
        assert pods["hex"]["priorityClassName"] == "low"

    @pytest.mark.timeout(10)
    def test_armada_jobs_keep_their_own_class(self, monkeypatch, capsys):
        """Armada maps k8s classes to its non-preemptible default (#183)."""
        import json
        from hexbuild.k8s.armada import DEFAULT_ARMADA_PRIORITY_CLASS
        with tempfile.TemporaryDirectory() as tmpdir:
            self._pods(tmpdir, monkeypatch, backend="armada")
            files = list(Path(tmpdir).glob("armada-*hex*"))
            assert files
            text = "".join(f.read_text() for f in files)
        assert "opportunistic" not in text
        assert DEFAULT_ARMADA_PRIORITY_CLASS in text
        assert "Hex priority: set by the Armada job set" in capsys.readouterr().out


class TestMultiYearRasterWorkflow:
    """`raster-workflow --years` builds an annual series as one collection
    (issue #172): a COG per year and one hex tree partitioned by year."""

    CONUS = [12, 14, 20, 50, 71, 78]
    YEARS = "1985,2000-2001"

    def _generate(self, tmpdir, monkeypatch, cog=True, **kwargs):
        import hexbuild.raster.cog as cogmod
        monkeypatch.setattr(cogmod, "is_cog", lambda *a, **k: cog)
        kwargs.setdefault("source_urls", "s3://src/nlcd_{year}.tif")
        kwargs.setdefault("years", self.YEARS)
        generate_raster_workflow(
            dataset_name="land-cover/nlcd", bucket="public-land-cover",
            output_dir=tmpdir, h3_resolution=8, **kwargs)
        return lambda step: yaml.safe_load(open(Path(tmpdir) / f"land-cover-nlcd-{step}.yaml"))

    @staticmethod
    def _run(job, index, program="hexbuild"):
        import subprocess
        script = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
        script = script.replace(program, "echo RAN:")
        env = {"PATH": "/usr/bin:/bin"}
        if index is not None:
            env["JOB_COMPLETION_INDEX"] = str(index)
        return subprocess.run(["bash", "-c", script], capture_output=True, text=True, env=env)

    def test_parse_years(self):
        from hexbuild.k8s.workflows import parse_years
        assert parse_years("1985, 1990,2015-2017,1990") == [1985, 1990, 2015, 2016, 2017]
        assert parse_years([2001, 1999]) == [1999, 2001]
        assert parse_years(None) is None
        for bad in ("2020-2015", "x", ","):
            with pytest.raises(ValueError):
                parse_years(bad)

    @pytest.mark.timeout(10)
    def test_index_selects_year_and_h0(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._generate(tmpdir, monkeypatch, h0_subset=self.CONUS)("hex")
            assert job["spec"]["completions"] == 3 * 6
            # Index 7 is the second year's second h0 position.
            run = self._run(job, 7)
            assert run.returncode == 0, run.stderr
            assert 'nlcd_2000.tif' in run.stdout
            assert "--h0-index 14" in run.stdout
            assert "s3://public-land-cover/land-cover/nlcd/hex/year=2000/" in run.stdout

    @pytest.mark.timeout(10)
    def test_index_past_the_end_fails_loudly(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._generate(tmpdir, monkeypatch, h0_subset=self.CONUS)("hex")
            for index in (18, None):
                run = self._run(job, index)
                assert run.returncode == 1, run.stdout
                assert "RAN:" not in run.stdout

    @pytest.mark.timeout(10)
    def test_armada_literal_index_is_valid_bash(self, monkeypatch):
        """The converter rewrites ${JOB_COMPLETION_INDEX} to a literal, which
        must still be arithmetic bash can evaluate."""
        from hexbuild.k8s.armada import _replace_completion_index
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._generate(tmpdir, monkeypatch, h0_subset=self.CONUS)("hex")
            _replace_completion_index(job["spec"]["template"]["spec"], 17)
            run = self._run(job, None)
            assert run.returncode == 0, run.stderr
            assert 'nlcd_2001.tif' in run.stdout and "--h0-index 78" in run.stdout

    @pytest.mark.timeout(30)
    def test_sub_h0_chunks_are_merged_per_year(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            step = self._generate(tmpdir, monkeypatch, h0_subset=self.CONUS, chunk_resolution=1)
            hex_job, merge = step("hex"), step("merge")
            per_year = hex_job["spec"]["completions"] // 3
            assert hex_job["spec"]["completions"] == per_year * 3
            run = self._run(hex_job, per_year + 2)
            assert run.returncode == 0, run.stderr
            assert "--chunk-index 2" in run.stdout
            assert "hex-chunks/year=2000/" in run.stdout
            run = self._run(merge, None)
            assert run.returncode == 0, run.stderr
            for year in (1985, 2000, 2001):
                assert (f"--chunks-dir s3://public-land-cover/land-cover/nlcd/hex-chunks/year={year} "
                        f"--output-dir s3://public-land-cover/land-cover/nlcd/hex/year={year} "
                        f"--expect-chunks {per_year}") in " ".join(run.stdout.split())

    @pytest.mark.timeout(10)
    def test_preprocess_writes_a_cog_per_year(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            step = self._generate(tmpdir, monkeypatch, cog=False, h0_subset=self.CONUS)
            pre, hex_job = step("preprocess-cog"), step("hex")
            assert pre["spec"]["completions"] == 3
            assert pre["spec"]["completionMode"] == "Indexed"
            assert "backoffLimit" not in pre["spec"]
            run = self._run(pre, 2)
            assert run.returncode == 0, run.stderr
            assert 'nlcd_2001.tif' in run.stdout
            assert "s3://public-land-cover/land-cover/nlcd-2001-cog.tif" in run.stdout
            run = self._run(hex_job, 0)
            assert "s3://public-land-cover/land-cover/nlcd-1985-cog.tif" in run.stdout

    @pytest.mark.timeout(10)
    def test_orchestrator_waits_scale_with_years(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            self._generate(tmpdir, monkeypatch, h0_subset=self.CONUS)
            wf = yaml.safe_load(open(Path(tmpdir) / "workflow.yaml"))
            script = wf["spec"]["template"]["spec"]["containers"][0]["args"][0]
            assert "wait_job land-cover-nlcd-hex geo-workflows 21600" in script

    @pytest.mark.timeout(10)
    def test_placeholder_and_years_must_come_together(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="placeholder"):
                self._generate(tmpdir, monkeypatch, source_urls="s3://src/nlcd.tif")
            with pytest.raises(ValueError, match="--years"):
                self._generate(tmpdir, monkeypatch, years=None)
            with pytest.raises(ValueError, match="output-cog-name"):
                self._generate(tmpdir, monkeypatch, cog=False, output_cog_name="nlcd.tif")

    @pytest.mark.timeout(10)
    def test_single_year_build_is_unchanged(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            job = self._generate(tmpdir, monkeypatch, source_urls="s3://src/x.tif",
                                 years=None, h0_subset=self.CONUS)("hex")
            cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert job["spec"]["completions"] == 6
            assert "YEAR" not in cmd and "year=" not in cmd


@pytest.mark.timeout(10)
def test_hex_manifest_states_its_cpu_request(monkeypatch):
    """NRP enforces no cpu quota, so a pod cannot read its request from the
    cgroup; the usage each chunk records takes it from CNG_POD_CPU (#183)."""
    import hexbuild.raster.cog as cog
    monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
    with tempfile.TemporaryDirectory() as tmpdir:
        generate_raster_workflow(dataset_name="cpudemo", source_urls="https://example.com/x.tif",
                                 bucket="b", output_dir=tmpdir, hex_cpu="6")
        job = yaml.safe_load(open(Path(tmpdir) / "cpudemo-hex.yaml"))
        env = {e["name"]: e.get("value") for e in
               job["spec"]["template"]["spec"]["containers"][0]["env"]}
        assert env["CNG_POD_CPU"] == "6"


class TestFractionsBesideMode:
    """A `fractions` build writes beside the `mode` build of the same layer
    instead of over it (issue #343): its own hex tree, job names, ConfigMap
    and checksums file, sharing only the COG both read."""

    COMMON = dict(dataset_name="worldcover-2021/peru", bucket="public-land-cover",
                  h3_resolution=10, parent_resolutions=[9, 8, 0],
                  value_column="lc_class", nodata_value=0,
                  h0_subset=[51, 69, 71, 89], chunk_resolution=2)

    def _build(self, root, monkeypatch, resampling, cog=False, **kwargs):
        import hexbuild.raster.cog as cogmod
        monkeypatch.setattr(cogmod, "is_cog", lambda *a, **k: cog)
        out = Path(root) / resampling
        kwargs = {"source_urls": "s3://public-land-cover/raw/worldcover-peru.tif",
                  **self.COMMON, **kwargs}
        generate_raster_workflow(output_dir=str(out), hex_resampling=resampling, **kwargs)
        docs = {}
        for f in out.glob("*.yaml"):
            for doc in yaml.safe_load_all(open(f)):
                if doc:
                    docs[f.name] = doc
        return out, docs

    @staticmethod
    def _names(docs):
        return {d["metadata"]["name"] for d in docs.values()
                if d.get("kind") in ("Job", "ConfigMap")}

    @staticmethod
    def _text(out):
        return "\n".join(f.read_text() for f in out.glob("*.yaml"))

    @pytest.mark.timeout(30)
    def test_no_shared_job_names(self, monkeypatch):
        with tempfile.TemporaryDirectory() as root:
            _, mode = self._build(root, monkeypatch, "mode")
            _, frac = self._build(root, monkeypatch, "fractions")
            assert not self._names(mode) & self._names(frac)
            assert "worldcover-2021-peru-fractions-hex" in self._names(frac)
            assert "worldcover-2021-peru-fractions-workflow" in self._names(frac)
            assert "worldcover-2021-peru-fractions-yamls" in self._names(frac)

    @pytest.mark.timeout(30)
    def test_fractions_writes_its_own_hex_tree(self, monkeypatch):
        with tempfile.TemporaryDirectory() as root:
            mode_out, _ = self._build(root, monkeypatch, "mode")
            frac_out, _ = self._build(root, monkeypatch, "fractions")
            base = "s3://public-land-cover/worldcover-2021/peru"
            mode_txt, frac_txt = self._text(mode_out), self._text(frac_out)
            for suffix in ("hex-fractions-chunks/", "hex-fractions"):
                assert f"{base}/{suffix}" in frac_txt
            assert f"{base}/hex/" not in frac_txt and f"{base}/hex-chunks" not in frac_txt
            assert f"{base}/hex-chunks" in mode_txt and "hex-fractions" not in mode_txt
            assert f"{base}-fractions.checksums.json" in frac_txt
            assert f"{base}.checksums.json" in mode_txt
            # The COG is the same file for both, warped with nearest.
            assert f"{base}-cog.tif" in frac_txt and f"{base}-cog.tif" in mode_txt

    @pytest.mark.timeout(30)
    def test_orchestrator_applies_the_fractions_jobs(self, monkeypatch):
        with tempfile.TemporaryDirectory() as root:
            out, docs = self._build(root, monkeypatch, "fractions")
            wf = docs["workflow.yaml"]
            script = wf["spec"]["template"]["spec"]["containers"][0]["args"][0]
            cm = docs["configmap.yaml"]
            for step in ("setup-bucket", "preprocess-cog", "hex", "merge", "render", "checksums"):
                name = f"worldcover-2021-peru-fractions-{step}"
                assert f"/yamls/{name}.yaml" in script
                assert f"{name}.yaml" in cm["data"]
            assert wf["spec"]["template"]["spec"]["volumes"][0]["configMap"]["name"] == \
                "worldcover-2021-peru-fractions-yamls"

    @pytest.mark.timeout(30)
    def test_unchunked_and_multi_year_fractions(self, monkeypatch):
        with tempfile.TemporaryDirectory() as root:
            out, docs = self._build(root, monkeypatch, "fractions", cog=True,
                                    chunk_resolution=0)
            cmd = docs["worldcover-2021-peru-fractions-hex.yaml"]["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "--output-parquet s3://public-land-cover/worldcover-2021/peru/hex-fractions/ " in cmd
        with tempfile.TemporaryDirectory() as root:
            out, docs = self._build(root, monkeypatch, "fractions", cog=True,
                                    source_urls="s3://src/wc_{year}.tif", years="2020-2021")
            merge = docs["worldcover-2021-peru-fractions-merge.yaml"]["spec"]["template"]["spec"]["containers"][0]["command"][2]
            assert "peru/hex-fractions-chunks/year=$YEAR" in merge
            assert "peru/hex-fractions/year=$YEAR" in merge
            # Beside the fractions build's own checksums, one file per year (#369).
            assert ("--usage-out s3://public-land-cover/worldcover-2021/"
                    "peru-fractions.year=$YEAR.usage.json") in merge

    @pytest.mark.timeout(30)
    def test_armada_conversion_follows_the_suffix(self, monkeypatch):
        with tempfile.TemporaryDirectory() as root:
            out, _ = self._build(root, monkeypatch, "fractions", backend="armada")
            names = {f.name for f in out.glob("armada-*.yaml")}
            assert "armada-worldcover-2021-peru-fractions-hex.yaml" in names


class TestRasterCutlineWorkflow:
    """`raster-workflow --cutline` adds the preprocess-cog step and passes the
    polygon through, quoted (#344)."""

    def _gen(self, tmpdir, monkeypatch, **kwargs):
        import hexbuild.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
        generate_raster_workflow(
            dataset_name="worldcover-2021/peru", source_urls="s3://b/worldcover.tif",
            bucket="public-land-cover", output_dir=tmpdir, nodata_value=0,
            hex_resampling="mode", **kwargs)
        return Path(tmpdir)

    @pytest.mark.timeout(10)
    def test_cutline_adds_preprocess_for_one_cog(self, monkeypatch):
        import shlex
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._gen(tmpdir, monkeypatch, cutline="s3://b/boundaries.parquet",
                            cutline_where="iso3 = 'PER'")
            job = yaml.safe_load(open(out / "worldcover-2021-peru-preprocess-cog.yaml"))
            cmd = job["spec"]["template"]["spec"]["containers"][0]["command"][2]
            args = shlex.split(cmd.split("hexbuild raster", 1)[1].split("\n\necho")[0]
                               .replace("\\\n", " "))
            assert args[args.index("--cutline") + 1] == "s3://b/boundaries.parquet"
            assert args[args.index("--cutline-where") + 1] == "iso3 = 'PER'"
            assert args[args.index("--resampling") + 1] == "nearest"
            hex_job = yaml.safe_load(open(out / "worldcover-2021-peru-hex.yaml"))
            assert "worldcover-2021/peru-cog.tif" in str(hex_job)

    @pytest.mark.timeout(10)
    def test_without_a_clip_a_cog_is_read_directly(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._gen(tmpdir, monkeypatch)
            assert not (out / "worldcover-2021-peru-preprocess-cog.yaml").exists()

    @pytest.mark.timeout(10)
    def test_target_resolution_adds_preprocess_for_one_cog(self, monkeypatch):
        """It used to be dropped for a single COG source."""
        with tempfile.TemporaryDirectory() as tmpdir:
            out = self._gen(tmpdir, monkeypatch, target_resolution=0.001)
            assert (out / "worldcover-2021-peru-preprocess-cog.yaml").exists()

    @pytest.mark.timeout(10)
    def test_bad_combinations_fail_at_generation(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="Pass one"):
                self._gen(tmpdir, monkeypatch, cutline="c.gpkg", target_extent=(0, 0, 1, 1))
            with pytest.raises(ValueError, match="needs --cutline"):
                self._gen(tmpdir, monkeypatch, cutline_where="x = 1")


class TestRasterValueUnits:
    """`--value-units` is checked at generation and reaches the hex job (#105)."""

    def _gen(self, tmpdir, monkeypatch, **kwargs):
        import hexbuild.raster.cog as cog
        monkeypatch.setattr(cog, "is_cog", lambda *a, **k: True)
        generate_raster_workflow(dataset_name="carbon/irrecoverable-2018",
                                 source_urls="s3://b/c.tif", bucket="public-carbon",
                                 output_dir=tmpdir, **kwargs)
        job = yaml.safe_load(open(Path(tmpdir) / "carbon-irrecoverable-2018-hex.yaml"))
        return job["spec"]["template"]["spec"]["containers"][0]["command"][2]

    @pytest.mark.timeout(10)
    def test_total_passes_units_to_the_hex_job(self, monkeypatch):
        import shlex
        with tempfile.TemporaryDirectory() as tmpdir:
            cmd = self._gen(tmpdir, monkeypatch, hex_resampling="total", value_units="Mg C ha-1")
            args = shlex.split(cmd.split("hexbuild raster", 1)[1])
            assert args[args.index("--hex-resampling") + 1] == "total"
            assert args[args.index("--value-units") + 1] == "Mg C ha-1"

    @pytest.mark.timeout(10)
    def test_contradictions_fail_before_anything_is_written(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError):
                self._gen(tmpdir, monkeypatch, hex_resampling="total")
            with pytest.raises(ValueError):
                self._gen(tmpdir, monkeypatch, hex_resampling="sum", value_units="Mg/ha")
            assert not list(Path(tmpdir).glob("*.yaml"))

    @pytest.mark.timeout(10)
    def test_sum_without_units_warns(self, monkeypatch, capsys):
        with tempfile.TemporaryDirectory() as tmpdir:
            self._gen(tmpdir, monkeypatch, hex_resampling="sum")
            assert "per-area density" in capsys.readouterr().out


class TestGpuNodeAffinity:
    """Issue #421: an opportunistic pod may use idle CPU on a GPU node, since
    GPU users preempt it; a default-priority pod only prefers to avoid GPU
    nodes. A required rule shut opportunistic jobs out of 162 of NRP's 541
    nodes."""

    @staticmethod
    def _pods(tmpdir, monkeypatch, **kwargs):
        import hexbuild.k8s.workflows as wf
        monkeypatch.setattr(wf, "_count_source_features", lambda *a, **k: 5000)
        monkeypatch.setattr(wf, "_detect_geometry_type", lambda *a, **k: "point")
        generate_dataset_workflow(dataset_name="mre/points", source_url="https://e.com/x.parquet",
                                  bucket="b", output_dir=tmpdir, h3_resolution=8,
                                  parent_resolutions=[0], **kwargs)
        pods = {}
        for f in Path(tmpdir).glob("mre-points-*.yaml"):
            job = yaml.safe_load(f.read_text())
            if job.get("kind") == "Job":
                pods[f.stem[len("mre-points-"):]] = job["spec"]["template"]["spec"]
        return pods

    @pytest.mark.timeout(10)
    def test_opportunistic_pods_have_no_gpu_affinity(self, monkeypatch):
        """The issue's reproduction: --priority-class opportunistic."""
        with tempfile.TemporaryDirectory() as tmpdir:
            pods = self._pods(tmpdir, monkeypatch, priority_class="opportunistic")
        for step in ("convert", "hex", "pmtiles"):
            assert pods[step]["priorityClassName"] == "opportunistic"
            assert "affinity" not in pods[step], step

    @pytest.mark.timeout(10)
    def test_default_priority_prefers_non_gpu_nodes(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            pods = self._pods(tmpdir, monkeypatch)
        for step in ("convert", "hex", "pmtiles"):
            node = pods[step]["affinity"]["nodeAffinity"]
            assert "requiredDuringSchedulingIgnoredDuringExecution" not in node, step
            [term] = node["preferredDuringSchedulingIgnoredDuringExecution"]
            assert term["weight"] == 100
            assert term["preference"]["matchExpressions"] == [{
                "key": "feature.node.kubernetes.io/pci-10de.present",
                "operator": "NotIn", "values": ["true"]}]

    @pytest.mark.timeout(10)
    def test_node_affinity_none_still_omits_it(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            pods = self._pods(tmpdir, monkeypatch, node_affinity="none")
        assert all("affinity" not in p for p in pods.values())

    def test_no_generated_pod_requires_a_non_gpu_node(self, monkeypatch):
        with tempfile.TemporaryDirectory() as tmpdir:
            self._pods(tmpdir, monkeypatch)
            text = "".join(f.read_text() for f in Path(tmpdir).glob("*.yaml"))
        assert "requiredDuringSchedulingIgnoredDuringExecution" not in text

    def test_the_opportunistic_sync_job_has_no_gpu_affinity(self):
        from hexbuild.k8s.workflows import generate_sync_job
        with tempfile.TemporaryDirectory() as tmpdir:
            out = generate_sync_job("sync-x", "nrp:a/b", "aws:c/d", output_file=f"{tmpdir}/s.yaml")
            pod = yaml.safe_load(Path(out).read_text())["spec"]["template"]["spec"]
        assert pod["priorityClassName"] == "opportunistic" and "affinity" not in pod
