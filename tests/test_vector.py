"""Unit tests for vector processing."""

import pytest
import duckdb
import tempfile
from pathlib import Path
import os
from unittest.mock import patch

from hexbuild.vector.h3_tiling import geom_to_h3_cells, setup_duckdb_connection, H3VectorProcessor, identify_id_column, parse_resolution_by_area
from hexbuild.vector.repartition import finish_repartition, repartition_by_h0, repartition_part
from hexbuild.hex_checks import assert_h3_columns_unsigned
from hexbuild.storage.s3 import configure_s3_credentials


class TestIDColumnIdentification:
    """Test ID column identification logic."""
    
    def test_standard_fid_column(self):
        """Test detection of standard FID column."""
        con = duckdb.connect()
        con.execute('CREATE TABLE test AS SELECT 1 as FID, 2 as value')
        
        id_col, is_unique = identify_id_column(con, 'test')
        assert id_col == 'FID'
        assert is_unique is True
        con.close()
    
    def test_case_insensitive_matching(self):
        """Test case-insensitive column matching."""
        con = duckdb.connect()
        con.execute('CREATE TABLE test AS SELECT 1 as ObjectID, 2 as value')
        
        id_col, is_unique = identify_id_column(con, 'test')
        assert id_col == 'ObjectID'
        assert is_unique is True
        con.close()
    
    def test_no_standard_id_column(self):
        """Test handling when no standard ID column exists."""
        con = duckdb.connect()
        con.execute('CREATE TABLE test AS SELECT 1 as MY_ID, 2 as value')
        
        id_col, is_unique = identify_id_column(con, 'test')
        assert id_col is None
        assert is_unique is False
        con.close()
    
    def test_non_unique_id_auto_detected(self):
        """Test warning for non-unique auto-detected ID column."""
        con = duckdb.connect()
        con.execute('CREATE TABLE test AS SELECT 1 as fid, 2 as value UNION ALL SELECT 1 as fid, 3 as value')
        
        # Auto-detected non-unique ID should warn but not raise
        id_col, is_unique = identify_id_column(con, 'test')
        assert id_col == 'fid'
        assert is_unique is False
        con.close()
    
    def test_non_unique_id_user_specified(self):
        """Test error for non-unique user-specified ID column."""
        con = duckdb.connect()
        con.execute('CREATE TABLE test AS SELECT 1 as my_id, 2 as value UNION ALL SELECT 1 as my_id, 3 as value')
        
        # User-specified non-unique ID should raise error
        with pytest.raises(ValueError, match="only.*unique values"):
            identify_id_column(con, 'test', specified_id_col='my_id')
        con.close()
    
    def test_user_specified_column(self):
        """Test using a user-specified ID column."""
        con = duckdb.connect()
        con.execute('CREATE TABLE test AS SELECT 1 as MY_ID, 2 as value')
        
        id_col, is_unique = identify_id_column(con, 'test', specified_id_col='MY_ID')
        assert id_col == 'MY_ID'
        assert is_unique is True
        con.close()
    
    def test_user_specified_column_case_insensitive(self):
        """Test case-insensitive matching for user-specified column."""
        con = duckdb.connect()
        con.execute('CREATE TABLE test AS SELECT 1 as MyColumn, 2 as value')
        
        # Should find 'MyColumn' even when user specifies 'mycolumn'
        id_col, is_unique = identify_id_column(con, 'test', specified_id_col='mycolumn')
        assert id_col == 'MyColumn'
        assert is_unique is True
        con.close()
    
    def test_user_specified_nonexistent_column(self):
        """Test error when user specifies a column that doesn't exist."""
        con = duckdb.connect()
        con.execute('CREATE TABLE test AS SELECT 1 as id, 2 as value')
        
        with pytest.raises(ValueError, match="not found in table"):
            identify_id_column(con, 'test', specified_id_col='nonexistent')
        con.close()
    
    def test_skip_uniqueness_check(self):
        """Test skipping uniqueness validation for performance."""
        con = duckdb.connect()
        con.execute('CREATE TABLE test AS SELECT 1 as fid, 2 as value UNION ALL SELECT 1 as fid, 3 as value')
        
        # Should not check uniqueness when disabled
        id_col, is_unique = identify_id_column(con, 'test', check_uniqueness=False)
        assert id_col == 'fid'
        assert is_unique is True  # Returns True when check is skipped
        con.close()
    
    def test_common_id_column_priority(self):
        """Test that common ID columns are checked in priority order."""
        con = duckdb.connect()
        # Table with multiple possible ID columns - should pick 'fid' first
        con.execute('CREATE TABLE test AS SELECT 1 as fid, 2 as id, 3 as uid, 4 as value')
        
        id_col, is_unique = identify_id_column(con, 'test')
        assert id_col == 'fid'  # Should pick 'fid' first in priority list
        con.close()


class TestS3Connection:
    """Test S3 connection and credential configuration."""
    
    @pytest.mark.timeout(5)
    def test_s3_credential_configuration(self):
        """Test that S3 credentials are properly configured for anonymous public access (smoke test)."""
        with patch.dict(os.environ, {
            "AWS_ACCESS_KEY_ID": "",
            "AWS_SECRET_ACCESS_KEY": "",
            "AWS_S3_ENDPOINT": "s3-west.nrp-nautilus.io",
            "AWS_HTTPS": "TRUE",
        }):
            con = setup_duckdb_connection()
            
            # Test the function we're actually testing
            configure_s3_credentials(con)
            
            # Verify the secret was created (this is just a smoke test, doesn't verify it works)
            result = con.execute("SELECT name, type FROM duckdb_secrets()").fetchall()
            secret_names = [row[0] for row in result]
            assert 's3_secret' in secret_names, "S3 secret should be created"
            
            con.close()
    
    @pytest.mark.timeout(30)
    @pytest.mark.integration
    def test_s3_network_connection(self):
        """Test that we can actually connect to S3 and read metadata (no processing)."""
        with patch.dict(os.environ, {
            "AWS_ACCESS_KEY_ID": "",
            "AWS_SECRET_ACCESS_KEY": "",
            "AWS_S3_ENDPOINT": "s3-west.nrp-nautilus.io",
            "AWS_HTTPS": "TRUE",
        }):
            con = setup_duckdb_connection()
            configure_s3_credentials(con)
            
            try:
                # Just read row count - tests network connection and S3 access
                # Using the same bucket as the working example
                result = con.execute(
                    "SELECT COUNT(*) as cnt FROM read_parquet('s3://public-mappinginequality/mappinginequality.parquet') LIMIT 1"
                ).fetchone()
                
                assert result is not None, "Should get result from S3"
                assert result[0] > 0, "Should have rows in the dataset"
                print(f"Successfully read S3 metadata: {result[0]} rows")
                con.close()
            except Exception as e:
                con.close()
                pytest.skip(f"S3 network connection failed: {e}")
    
    @pytest.mark.timeout(120)
    @pytest.mark.integration
    def test_s3_public_read_with_processing(self):
        """Test reading from public S3 bucket and processing (full integration test)."""
        # This test hits the network and processes a small chunk from S3
        # It's marked as integration and has a 120-second timeout
        with tempfile.TemporaryDirectory() as tmpdir:
            with patch.dict(os.environ, {
                "AWS_ACCESS_KEY_ID": "",
                "AWS_SECRET_ACCESS_KEY": "",
                "AWS_S3_ENDPOINT": "s3-west.nrp-nautilus.io",
                "AWS_HTTPS": "TRUE",
            }):
                # Use source parquet with geometry from the bucket
                processor = H3VectorProcessor(
                    input_url="s3://public-mappinginequality/mappinginequality.parquet",
                    output_url=tmpdir,
                    h3_resolution=10,
                    chunk_size=10
                )
                
                try:
                    # Process just the first chunk (10 rows)
                    print("Starting process_chunk...")
                    output_file = processor.process_chunk(0)
                    
                    assert output_file is not None, "Chunk should be processed"
                    assert Path(output_file).exists(), "Output file should exist"
                    
                    # Verify the output has expected structure
                    result = processor.con.execute(f"SELECT * FROM read_parquet('{output_file}')").fetchdf()
                    assert len(result) > 0, "Should have processed some rows"
                    assert 'h10' in result.columns, "Should have h10 column"
                    print(f"Successfully processed {len(result)} rows")
                    
                    processor.con.close()
                except Exception as e:
                    processor.con.close()
                    # If this fails, it might be due to network issues or endpoint configuration
                    pytest.skip(f"S3 integration test failed (may be network/endpoint issue): {e}")


class TestH3Functions:
    """Test H3 utility functions."""
    
    @pytest.mark.timeout(5)
    def test_setup_duckdb_connection(self):
        """Test DuckDB connection setup with H3 extension."""
        con = setup_duckdb_connection()
        
        # Verify H3 extension is loaded
        result = con.execute("""
            SELECT h3_latlng_to_cell(37.7749, -122.4194, 10)::UBIGINT as h3_cell
        """).fetchone()
        
        assert result[0] > 0  # Should return a valid H3 cell ID
        con.close()
    
    @pytest.mark.timeout(5)
    def test_geom_to_h3_cells_simple(self):
        """Test converting geometry to H3 cells."""
        con = setup_duckdb_connection()
        
        # Create simple test data with a point geometry using ST_GeomFromText
        con.execute("""
            CREATE TABLE test_geom AS 
            SELECT 
                1 as id,
                ST_GeomFromText('POINT(-122.4194 37.7749)') as geom
        """)
        
        # Generate H3 cells
        sql = geom_to_h3_cells(con, "test_geom", zoom=10)
        
        # Execute and check result
        result = con.execute(f"SELECT * FROM ({sql})").fetchdf()
        
        assert len(result) > 0
        assert 'h3id' in result.columns
        assert 'id' in result.columns
        
        con.close()
    
    @pytest.mark.timeout(5)
    def test_geom_to_h3_cells_polygon(self):
        """Test converting polygon to H3 cells."""
        con = setup_duckdb_connection()
        
        # Create a small polygon
        con.execute("""
            CREATE TABLE test_poly AS 
            SELECT 
                1 as id,
                'test' as name,
                ST_GeomFromText('POLYGON((
                    -122.5 37.7, 
                    -122.4 37.7, 
                    -122.4 37.8, 
                    -122.5 37.8, 
                    -122.5 37.7
                ))') as geom
        """)
        
        sql = geom_to_h3_cells(con, "test_poly", zoom=8, keep_cols=['id', 'name'])
        result = con.execute(f"SELECT * FROM ({sql})").fetchdf()
        
        assert len(result) > 0
        assert 'h3id' in result.columns
        assert 'id' in result.columns
        assert 'name' in result.columns
        assert result['name'].iloc[0] == 'test'

        con.close()

    @pytest.mark.timeout(10)
    def test_subcell_polygon_gets_representative_cell(self):
        """A polygon smaller than one H3 cell falls back to one representative cell (#104)."""
        con = setup_duckdb_connection()
        # ~50 m x 50 m polygon, far smaller than a res-8 cell (~0.74 km²).
        con.execute("""
            CREATE TABLE tiny AS
            SELECT 1::BIGINT AS _cng_fid,
                   ST_GeomFromText('POLYGON((10.00010 10.00010,10.00060 10.00010,10.00060 10.00060,10.00010 10.00060,10.00010 10.00010))') AS geom
        """)
        sql = geom_to_h3_cells(con, "tiny", zoom=8)
        n = con.execute(f"SELECT len(h3id) FROM ({sql})").fetchone()[0]
        con.close()
        assert n == 1, f"sub-cell polygon should yield one fallback cell, got {n}"

    @pytest.mark.timeout(10)
    def test_subcell_multipolygon_part_preserved(self):
        """A sub-cell MULTIPOLYGON part is preserved via the fallback, not dropped (#104)."""
        con = setup_duckdb_connection()
        con.execute("""
            CREATE TABLE tinymp AS
            SELECT 1::BIGINT AS _cng_fid,
                   ST_GeomFromText('MULTIPOLYGON(((10.0001 10.0001,10.0006 10.0001,10.0006 10.0006,10.0001 10.0006,10.0001 10.0001)))') AS geom
        """)
        sql = geom_to_h3_cells(con, "tinymp", zoom=8)
        n = con.execute(f"SELECT len(h3id) FROM ({sql})").fetchone()[0]
        con.close()
        assert n >= 1

    @pytest.mark.timeout(10)
    def test_collection_with_a_line_part_does_not_fail_the_polyfill(self):
        """ST_Dump leaves a LINESTRING from a GEOMETRYCOLLECTION; the WKB polyfill
        raises on non-polygons, so that part must get the fallback, not an error."""
        con = setup_duckdb_connection()
        con.execute("""
            CREATE TABLE gc AS
            SELECT 1::BIGINT AS _cng_fid,
                   ST_GeomFromText('GEOMETRYCOLLECTION(POLYGON((10 10,10.1 10,10.1 10.1,10 10.1,10 10)),LINESTRING(11 11,11.0001 11.0001))') AS geom
        """)
        sql = geom_to_h3_cells(con, "gc", zoom=8)
        lens = sorted(r[0] for r in con.execute(f"SELECT len(h3id) FROM ({sql})").fetchall())
        con.close()
        assert len(lens) == 2 and lens[0] == 1 and lens[1] > 1, lens

    @pytest.mark.timeout(10)
    def test_swapped_coordinate_polygon_stays_empty(self):
        """The fallback is gated on valid latitude: swapped (lat,lon) input stays
        empty so the downstream swapped-coordinate check still raises (#104)."""
        con = setup_duckdb_connection()
        # Y values (~122) are outside H3's valid latitude range, so the fallback
        # must NOT fire (it would feed an invalid latitude into h3_latlng_to_cell).
        con.execute("""
            CREATE TABLE swapped AS
            SELECT 1::BIGINT AS _cng_fid,
                   ST_GeomFromText('POLYGON((10 122.0001,10.0005 122.0001,10.0005 122.0006,10 122.0006,10 122.0001))') AS geom
        """)
        sql = geom_to_h3_cells(con, "swapped", zoom=8)
        n = con.execute(f"SELECT len(h3id) FROM ({sql})").fetchone()[0]
        con.close()
        assert n == 0, "swapped-coordinate polygon must stay empty for the QC to catch it"

    @pytest.mark.timeout(5)
    def test_h3_parent_resolution(self):
        """Test H3 parent cell calculation."""
        con = setup_duckdb_connection()
        
        # Get a cell and its parent
        result = con.execute("""
            WITH cell AS (
                SELECT h3_latlng_to_cell(37.7749, -122.4194, 10)::UBIGINT as h10
            )
            SELECT 
                h10,
                h3_cell_to_parent(h10, 9)::UBIGINT as h9,
                h3_cell_to_parent(h10, 8)::UBIGINT as h8,
                h3_cell_to_parent(h10, 0)::UBIGINT as h0
            FROM cell
        """).fetchdf()
        
        assert result['h10'].iloc[0] > 0
        assert result['h9'].iloc[0] > 0
        assert result['h8'].iloc[0] > 0
        assert result['h0'].iloc[0] > 0
        
        # Parent cells should be different from child
        assert result['h10'].iloc[0] != result['h9'].iloc[0]

        con.close()

    @pytest.mark.timeout(20)
    def test_circumpolar_polygon_is_split_before_polyfill(self):
        """A polygon spanning the full 360 deg of longitude must fill its band,
        not collapse to ~1 cell. H3 polygon_to_cells reads a >180-deg ring as the
        minimal-area side, so the pipeline splits it into <180-deg bands (#145)."""
        con = setup_duckdb_connection()
        # Full -180..180 x -78..-50 band (CCAMLR-shaped) plus a normal box.
        con.execute("""
            CREATE TABLE feats AS
            SELECT 'ccamlr' AS id,
                   ST_GeomFromText('POLYGON((-180 -78,180 -78,180 -50,-180 -50,-180 -78))') AS geom
            UNION ALL
            SELECT 'normal' AS id,
                   ST_GeomFromText('POLYGON((-100 -70,-50 -70,-50 -50,-100 -50,-100 -70))') AS geom
        """)
        sql = geom_to_h3_cells(con, "feats", zoom=3, keep_cols=['id'])
        con.execute(f"CREATE TABLE arrs AS SELECT * FROM ({sql})")

        # Circumpolar feature now fills thousands of cells (was ~0 before the split).
        n_ccamlr = con.execute(
            "SELECT sum(len(h3id)) FROM arrs WHERE id = 'ccamlr'"
        ).fetchone()[0]
        assert n_ccamlr > 1000, f"circumpolar band should fill its band, got {n_ccamlr}"

        # Band boundaries must not double-count cells (each cell centre lands in one band).
        distinct, total = con.execute("""
            SELECT count(DISTINCT cell), count(*)
            FROM (SELECT UNNEST(h3id) AS cell FROM arrs WHERE id = 'ccamlr')
        """).fetchone()
        assert distinct == total, f"band split duplicated {total - distinct} boundary cells"

        # The normal polygon is untouched: single row via the fast path.
        n_rows_normal = con.execute(
            "SELECT count(*) FROM arrs WHERE id = 'normal'"
        ).fetchone()[0]
        assert n_rows_normal == 1, "sub-180-deg polygon should not be band-split"
        con.close()

    @pytest.mark.timeout(20)
    def test_circumpolar_polygon_split_variable_resolution(self):
        """The transmeridian split also applies on the variable-resolution path (#145)."""
        con = setup_duckdb_connection()
        con.execute("""
            CREATE TABLE feats AS
            SELECT 'ccamlr' AS id,
                   ST_GeomFromText('POLYGON((-180 -78,180 -78,180 -50,-180 -50,-180 -78))') AS geom
        """)
        rba = parse_resolution_by_area("12:5,3")  # large features hex at res 3
        sql = geom_to_h3_cells(con, "feats", zoom=8, keep_cols=['id'], resolution_by_area=rba)
        n = con.execute(f"SELECT sum(len(h3id)) FROM ({sql})").fetchone()[0]
        con.close()
        assert n > 1000, f"circumpolar band should fill its band on the var-res path, got {n}"


class TestLineGeometryH3:
    """Test H3 cell generation for LineString geometries (sliver buffer + overlap polyfill)."""

    @pytest.mark.timeout(10)
    def test_linestring_produces_h3_cells(self):
        """A simple LineString should produce H3 cells via buffer."""
        con = setup_duckdb_connection()
        con.execute("""
            CREATE TABLE test_line AS
            SELECT
                1 as id,
                ST_GeomFromText('LINESTRING(-122.5 37.7, -122.4 37.8)') as geom
        """)

        sql = geom_to_h3_cells(con, "test_line", zoom=8)
        result = con.execute(f"SELECT * FROM ({sql})").fetchdf()

        assert len(result) > 0, "LineString should produce at least one H3 cell"
        assert 'h3id' in result.columns
        assert 'id' in result.columns
        con.close()

    @pytest.mark.timeout(10)
    def test_linestring_cells_are_continuous(self):
        """H3 cells along a line should form a connected set (no gaps)."""
        con = setup_duckdb_connection()
        # A straight-ish line spanning several H3 res-8 cells
        con.execute("""
            CREATE TABLE test_line AS
            SELECT
                1 as id,
                ST_GeomFromText('LINESTRING(-122.5 37.7, -122.3 37.7)') as geom
        """)

        sql = geom_to_h3_cells(con, "test_line", zoom=8)
        result = con.execute(f"""
            SELECT DISTINCT UNNEST(h3id) AS cell FROM ({sql})
        """).fetchdf()

        cells = set(result['cell'].tolist())
        assert len(cells) >= 2, "Line spanning ~20 km should cover multiple H3 res-8 cells"

        # Check connectivity: every cell should have at least one neighbor in the set
        for cell in cells:
            neighbors = set(
                con.execute(f"SELECT UNNEST(h3_grid_disk({cell}::UBIGINT, 1))::UBIGINT").fetchdf().iloc[:, 0].tolist()
            )
            assert len(neighbors & cells) >= 2, (
                f"Cell {cell} has no neighbors in the set — gap in coverage"
            )
        con.close()

    @pytest.mark.timeout(10)
    def test_multilinestring_produces_h3_cells(self):
        """MultiLineString should also produce H3 cells."""
        con = setup_duckdb_connection()
        con.execute("""
            CREATE TABLE test_mline AS
            SELECT
                1 as id,
                ST_GeomFromText('MULTILINESTRING((-122.5 37.7, -122.4 37.8), (-122.3 37.75, -122.2 37.85))') as geom
        """)

        sql = geom_to_h3_cells(con, "test_mline", zoom=8)
        result = con.execute(f"SELECT * FROM ({sql})").fetchdf()

        assert len(result) > 0, "MultiLineString should produce H3 cells"
        con.close()

    @pytest.mark.timeout(15)
    def test_linestring_end_to_end_processing(self):
        """Test full H3VectorProcessor pipeline with LineString data."""
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            con.execute(f"""
                CREATE TABLE test_data AS
                SELECT
                    i as id,
                    ST_GeomFromText(
                        'LINESTRING(-122.5 37.7, -122.4 37.75, -122.3 37.8)'
                    ) as geom
                FROM range(3) t(i)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()

            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''

            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                h3_resolution=8,
                parent_resolutions=[0],
                chunk_size=10,
            )
            output_file = processor.process_chunk(0)

            assert output_file is not None
            assert Path(output_file).exists()

            result_con = setup_duckdb_connection()
            result = result_con.execute(f"SELECT * FROM read_parquet('{output_file}')").fetchdf()

            assert 'h8' in result.columns
            assert 'h0' in result.columns
            assert 'id' in result.columns
            # Each of the 3 lines should produce cells
            assert len(result['id'].unique()) == 3
            assert len(result) >= 3, "Each line should produce at least one cell"

            result_con.close()
            processor.con.close()

    @pytest.mark.timeout(10)
    def test_mixed_geometry_types(self):
        """Mixed polygon + line geometries should both produce H3 cells."""
        con = setup_duckdb_connection()
        con.execute("""
            CREATE TABLE test_mixed AS
            SELECT 1 as id,
                   ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))') as geom
            UNION ALL
            SELECT 2 as id,
                   ST_GeomFromText('LINESTRING(-122.3 37.7, -122.2 37.8)') as geom
        """)

        sql = geom_to_h3_cells(con, "test_mixed", zoom=8)
        result = con.execute(f"SELECT * FROM ({sql})").fetchdf()

        ids_with_cells = set(result['id'].tolist())
        assert 1 in ids_with_cells, "Polygon should produce H3 cells"
        assert 2 in ids_with_cells, "LineString should produce H3 cells"
        con.close()

    # A USGS Ecological Coastal Units segment at 59.3N (issue #239). The old
    # degree-width buffer + center containment dropped 880e2d7817fffff, the cell
    # holding the line's first vertex.
    _ISSUE_239_COORDS = [
        (-69.74939742099997, 59.31287451400004),
        (-69.74804911099994, 59.31264979500003),
        (-69.74236448199997, 59.314070953000055),
        (-69.74114115399993, 59.31398560500003),
    ]

    @staticmethod
    def _cells_on_line(con, coords, res):
        """Cells of points spaced every ~1/50 edge along the line: the cells it
        passes through, to within that sampling."""
        step = con.execute(
            f"SELECT h3_get_hexagon_edge_length_avg({res}, 'km') / 111.32 / 50"
        ).fetchone()[0]
        pts = []
        for (x0, y0), (x1, y1) in zip(coords, coords[1:]):
            n = max(1, int(max(abs(x1 - x0), abs(y1 - y0)) / step))
            pts += [(x0 + (x1 - x0) * i / n, y0 + (y1 - y0) * i / n) for i in range(n + 1)]
        values = ", ".join(f"({y}, {x})" for x, y in pts)
        return {
            r[0] for r in con.execute(
                f"SELECT DISTINCT h3_latlng_to_cell(lat, lng, {res}) "
                f"FROM (VALUES {values}) t(lat, lng)"
            ).fetchall()
        }

    @staticmethod
    def _wkt(coords):
        return "LINESTRING(" + ", ".join(f"{x} {y}" for x, y in coords) + ")"

    @pytest.mark.timeout(10)
    def test_issue_239_mre_keeps_vertex_cell(self):
        """Every cell holding a vertex of the line is indexed (issue #239)."""
        con = setup_duckdb_connection()
        con.execute(f"CREATE TABLE t AS SELECT 1 AS id, "
                    f"ST_GeomFromText('{self._wkt(self._ISSUE_239_COORDS)}') AS geom")
        sql = geom_to_h3_cells(con, "t", zoom=8)
        got = {r[0] for r in con.execute(
            f"SELECT DISTINCT h3_h3_to_string(UNNEST(h3id)) FROM ({sql})").fetchall()}
        assert '880e2d7817fffff' in got
        con.close()

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("lat", [0.0, 30.0, 45.0, 60.0, 75.0, 85.0])
    def test_line_covers_every_cell_it_passes_through(self, lat):
        """No cell the line crosses is dropped, at any latitude (issue #239).

        The old buffer was one edge in *degrees*, so its east-west ground width
        shrank by cos(lat); an east-west zigzag at high latitude lost most of the
        cells it clipped.
        """
        con = setup_duckdb_connection()
        edge_deg = 0.531414010 / 111.32
        coords = [(-100.0 + i * 2 * edge_deg, lat + (i % 2) * 0.3 * edge_deg)
                  for i in range(12)]
        con.execute(f"CREATE TABLE t AS SELECT 1 AS id, "
                    f"ST_GeomFromText('{self._wkt(coords)}') AS geom")
        sql = geom_to_h3_cells(con, "t", zoom=8)
        got = {r[0] for r in con.execute(
            f"SELECT DISTINCT UNNEST(h3id) FROM ({sql})").fetchall()}
        expected = self._cells_on_line(con, coords, 8)
        assert expected - got == set()
        # The sliver buffer adds no lateral swath: only cells the line touches.
        assert len(got) <= len(expected) + 2
        con.close()

    @pytest.mark.timeout(10)
    def test_line_coverage_variable_resolution(self):
        """The --resolution-by-area path polyfills lines the same way (issue #239)."""
        con = setup_duckdb_connection()
        con.execute(f"CREATE TABLE t AS SELECT 1 AS id, "
                    f"ST_GeomFromText('{self._wkt(self._ISSUE_239_COORDS)}') AS geom")
        sql = geom_to_h3_cells(
            con, "t", zoom=8, resolution_by_area=parse_resolution_by_area("12:8,6")
        )
        got = {r[0] for r in con.execute(
            f"SELECT DISTINCT UNNEST(h3id) FROM ({sql})").fetchall()}
        assert self._cells_on_line(con, self._ISSUE_239_COORDS, 8) - got == set()
        con.close()


class TestVectorProcessing:
    """Test complete vector processing workflows."""
    
    @pytest.mark.timeout(5)
    def test_h3_vector_processor_init(self):
        """Test H3VectorProcessor initialization without credentials."""
        with tempfile.TemporaryDirectory() as tmpdir:
            # Create test geoparquet file
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            con.execute(f"""
                CREATE TABLE test_data AS 
                SELECT 
                    1 as id,
                    'feature1' as name,
                    ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))') as geom
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()
            
            # Test initialization with empty credentials (for read-only public access)
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            
            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                h3_resolution=8,
                chunk_size=100,
                intermediate_chunk_size=10
            )
            
            assert processor.input_url == test_parquet
            assert processor.output_url == tmpdir
            assert processor.h3_resolution == 8
            assert processor.chunk_size == 100
            assert processor.intermediate_chunk_size == 10
            
            processor.con.close()
    
    @pytest.mark.timeout(10)
    def test_two_pass_processing_intermediate_file(self):
        """Test that two-pass processing creates and cleans up intermediate file."""
        with tempfile.TemporaryDirectory() as tmpdir:
            # Create test data with multiple features to ensure array creation
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            con.execute(f"""
                CREATE TABLE test_data AS 
                SELECT 
                    ROW_NUMBER() OVER () as id,
                    'feature' || ROW_NUMBER() OVER () as name,
                    ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))') as geom
                FROM range(3)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()
            
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            
            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                h3_resolution=8,
                parent_resolutions=[0],
                chunk_size=5,
                intermediate_chunk_size=2
            )
            
            # Track intermediate file creation
            from pathlib import Path as PathLib
            intermediate_files_before = set(PathLib('/tmp').iterdir())
            
            # Process chunk
            output_file = processor.process_chunk(0)
            
            # Check intermediate file was created during processing
            # (It should be cleaned up after, so we can't check it now)
            assert output_file is not None
            assert Path(output_file).exists()
            
            # Verify output has expected structure
            result_con = setup_duckdb_connection()
            result = result_con.execute(f"SELECT * FROM read_parquet('{output_file}')").fetchdf()
            
            assert 'h8' in result.columns
            assert 'h0' in result.columns
            assert 'id' in result.columns
            assert len(result) > 0
            
            # Verify intermediate file was cleaned up
            intermediate_files_after = set(PathLib('/tmp').iterdir())
            new_intermediate_files = [f.name for f in (intermediate_files_after - intermediate_files_before) 
                                     if f.name.startswith('h3_intermediate')]
            assert len(new_intermediate_files) == 0, f"Intermediate files not cleaned up: {new_intermediate_files}"
            
            result_con.close()
            processor.con.close()
    
    @pytest.mark.timeout(10)
    def test_small_intermediate_chunk_size(self):
        """Test processing with very small intermediate_chunk_size to verify batching.
        
        IMPORTANT: Each polygon's ID should be preserved in ALL its H3 cells.
        So polygon ID=0 generates cells with ID=0, polygon ID=1 generates cells with ID=1, etc.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            # Create 5 different polygons, each with unique ID
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            
            # First verify the input data has correct IDs
            con.execute(f"""
                CREATE TABLE test_data AS 
                SELECT 
                    i as id,
                    ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))') as geom
                FROM range(5) t(i)
            """)
            
            # Verify input has 5 rows with IDs 0-4
            input_check = con.execute("SELECT id FROM test_data ORDER BY id").fetchdf()
            assert len(input_check) == 5, f"Expected 5 input rows, got {len(input_check)}"
            assert list(input_check['id']) == [0, 1, 2, 3, 4], f"Input IDs incorrect: {list(input_check['id'])}"
            
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()
            
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            
            # Use very small intermediate_chunk_size to force multiple batches in pass 2
            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                h3_resolution=8,
                parent_resolutions=[0],
                chunk_size=10,
                intermediate_chunk_size=1  # Process 1 row at a time in pass 2
            )
            
            output_file = processor.process_chunk(0)
            
            assert output_file is not None
            assert Path(output_file).exists()
            
            # Verify output is correct despite small batch size
            result_con = setup_duckdb_connection()
            result = result_con.execute(f"SELECT * FROM read_parquet('{output_file}') ORDER BY id, h8").fetchdf()
            
            assert 'h8' in result.columns
            assert 'h0' in result.columns
            assert 'id' in result.columns
            
            # Critical test: All 5 polygon IDs should be preserved in output
            # Each polygon generates one or more H3 cells, but ALL cells from that polygon keep its ID
            unique_ids = sorted(result['id'].unique())
            assert len(unique_ids) == 5, f"Expected 5 unique polygon IDs (0-4), got {len(unique_ids)}: {unique_ids}"
            assert unique_ids == [0, 1, 2, 3, 4], f"Expected IDs 0-4, got {unique_ids}"
            
            # Verify we have at least as many output rows as input polygons
            assert len(result) >= 5, f"Expected at least 5 output rows, got {len(result)}"
            
            # Verify each ID appears at least once (could appear multiple times if polygon generates multiple cells)
            for expected_id in [0, 1, 2, 3, 4]:
                id_count = len(result[result['id'] == expected_id])
                assert id_count > 0, f"ID {expected_id} missing from output!"
            
            result_con.close()
            processor.con.close()
    
    @pytest.mark.timeout(15)
    def test_multipolygon_no_duplicate_feature_cell_rows(self):
        """A MultiPolygon whose parts share cells must not emit duplicate
        (feature, cell) rows (issue #150).

        Two overlapping parts polyfill to overlapping cell sets. Before the fix,
        Pass 2 unnested each part independently and wrote a row per part per cell,
        byte-identically duplicating every shared cell and inflating downstream
        SUM/area aggregates. intermediate_chunk_size=1 forces the two parts into
        separate Pass-2 batches, so this also proves the dedup happens on the
        fully assembled per-chunk file, not merely within a batch.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            # fid=1: MultiPolygon with two overlapping parts (guaranteed shared
            #        cells). fid=2: a single-part Polygon control (never dup'd).
            con.execute(f"""
                CREATE TABLE test_data AS
                SELECT * FROM (VALUES
                    (1, ST_GeomFromText('MULTIPOLYGON(((-122.5 37.7,-122.4 37.7,-122.4 37.8,-122.5 37.8,-122.5 37.7)),((-122.45 37.72,-122.35 37.72,-122.35 37.82,-122.45 37.82,-122.45 37.72)))')),
                    (2, ST_GeomFromText('POLYGON((-121.5 36.7,-121.4 36.7,-121.4 36.8,-121.5 36.8,-121.5 36.7))'))
                ) t(id, geom)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()

            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''

            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                h3_resolution=8,
                parent_resolutions=[0],
                chunk_size=10,
                intermediate_chunk_size=1,  # force parts into separate pass-2 batches
            )
            output_file = processor.process_chunk(0)
            processor.con.close()

            rc = setup_duckdb_connection()
            try:
                total, distinct = rc.execute(f"""
                    SELECT COUNT(*), COUNT(DISTINCT (id, h8))
                    FROM read_parquet('{output_file}')
                """).fetchone()
                assert total == distinct, (
                    f"duplicate (feature, cell) rows: {total} rows vs {distinct} distinct"
                )

                # The multipart feature must still cover cells (fix removes dupes,
                # not the feature) and no single (id, cell) may repeat.
                worst = rc.execute(f"""
                    SELECT MAX(n) FROM (
                        SELECT COUNT(*) n FROM read_parquet('{output_file}')
                        GROUP BY id, h8
                    )
                """).fetchone()[0]
                assert worst == 1, f"a (feature, cell) pair repeats {worst} times"

                ids = {r[0] for r in rc.execute(
                    f"SELECT DISTINCT id FROM read_parquet('{output_file}')"
                ).fetchall()}
                assert ids == {1, 2}, f"expected both features present, got {ids}"
            finally:
                rc.close()

    @pytest.mark.timeout(5)
    def test_h3_vector_processor_process_chunk(self):
        """Test processing a single chunk of vector data."""
        with tempfile.TemporaryDirectory() as tmpdir:
            # Create test geoparquet file with multiple features
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            con.execute(f"""
                CREATE TABLE test_data AS 
                SELECT 
                    ROW_NUMBER() OVER () as id,
                    'feature' || ROW_NUMBER() OVER () as name,
                    ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))') as geom
                FROM range(5)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()
            
            # Test processing with empty credentials
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            
            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                h3_resolution=8,
                parent_resolutions=[0],
                chunk_size=5
            )
            
            # Process chunk 0
            output_file = processor.process_chunk(0)
            
            assert output_file is not None
            assert Path(output_file).exists()
            assert output_file == f"{tmpdir}/chunk_000000.parquet"
            
            # Verify output has expected columns
            result_con = setup_duckdb_connection()
            result = result_con.execute(f"SELECT * FROM read_parquet('{output_file}')").fetchdf()
            
            assert 'h8' in result.columns
            assert 'h0' in result.columns
            # ID column preserves original name
            assert 'id' in result.columns
            # Original attributes are no longer kept (only ID kept for minimal RAM usage)
            assert 'name' not in result.columns
            assert len(result) > 0
            
            result_con.close()
            processor.con.close()
    
    @pytest.mark.timeout(5)
    def test_h3_vector_processor_out_of_range(self):
        """Test that out of range chunk_id returns None."""
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            con.execute(f"""
                CREATE TABLE test_data AS 
                SELECT 
                    1 as id,
                    ST_GeomFromText('POINT(-122.4194 37.7749)') as geom
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()
            
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            
            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                chunk_size=5
            )
            
            # Try chunk 100 which doesn't exist
            output_file = processor.process_chunk(100)
            assert output_file is None
            
            processor.con.close()


class TestOversizedFeatureGuard:
    """Issue #107: a feature whose H3 cell array would exceed the 2GB/page limit
    must fail with a clear, actionable error instead of a C++ assertion."""

    def _make_source(self, tmpdir):
        src = f"{tmpdir}/polys.parquet"
        con = setup_duckdb_connection()
        # Feature 1: ~2deg box (~67k cells at res 8); Feature 2: tiny box.
        con.execute(f"""
            COPY (
                SELECT 1 AS _cng_fid, ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))') AS geom
                UNION ALL
                SELECT 2 AS _cng_fid, ST_GeomFromText('POLYGON((10 10,10.01 10,10.01 10.01,10 10.01,10 10))') AS geom
            ) TO '{src}' (FORMAT PARQUET)
        """)
        con.close()
        return src

    @pytest.mark.timeout(30)
    def test_oversized_feature_raises_clear_error(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            src = self._make_source(tmpdir)
            processor = H3VectorProcessor(
                input_url=src, output_url=f"{tmpdir}/out",
                h3_resolution=8, parent_resolutions=[0], chunk_size=500,
            )
            processor.max_cells_per_feature = 50_000  # below feature 1's ~67k estimate
            with pytest.raises(RuntimeError, match=r"_cng_fid=1 is too large"):
                processor._process_pass1(0)
            processor.con.close()

    def _guard_processor(self, tmpdir, features):
        src = f"{tmpdir}/polys.parquet"
        con = setup_duckdb_connection()
        rows = " UNION ALL ".join(
            f"SELECT {fid} AS _cng_fid, ST_GeomFromText('{wkt}') AS geom"
            for fid, wkt in features)
        con.execute(f"COPY ({rows}) TO '{src}' (FORMAT PARQUET)")
        con.close()
        processor = H3VectorProcessor(
            input_url=src, output_url=f"{tmpdir}/out",
            h3_resolution=8, parent_resolutions=[0], chunk_size=500,
        )
        processor.max_cells_per_feature = 50_000  # below a 2deg box's ~67k
        return processor

    @pytest.mark.timeout(30)
    def test_guard_fires_east_of_90_degrees(self):
        """ST_Area_Spheroid reads (lat, lon); unflipped, lon 100 is an invalid
        latitude and the area is NaN, which never exceeds the limit (#253)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            processor = self._guard_processor(tmpdir, [
                (1, "POLYGON((100 0,102 0,102 2,100 2,100 0))"),
            ])
            with pytest.raises(RuntimeError, match=r"_cng_fid=1 is too large"):
                processor._process_pass1(0)
            processor.con.close()

    @pytest.mark.timeout(30)
    def test_one_far_east_feature_does_not_hide_the_worst_one(self):
        """NaN sorts above every number, so an unflipped far-east feature used
        to be picked as the chunk's worst and disable the guard for all of it."""
        with tempfile.TemporaryDirectory() as tmpdir:
            processor = self._guard_processor(tmpdir, [
                (1, "POLYGON((0 0,2 0,2 2,0 2,0 0))"),  # the oversized one
                (2, "POLYGON((120 10,120.01 10,120.01 10.01,120 10.01,120 10))"),
            ])
            with pytest.raises(RuntimeError, match=r"_cng_fid=1 is too large"):
                processor._process_pass1(0)
            processor.con.close()

    @pytest.mark.timeout(30)
    def test_spheroid_area_matches_a_known_answer(self):
        """A 1x1 degree box at the equator is 12,308 km2 at any longitude."""
        from hexbuild.vector.h3_tiling import _spheroid_area_m2_sql
        con = setup_duckdb_connection()
        for lon in (10, 100, -150):
            box = (f"ST_GeomFromText('POLYGON(({lon} 0,{lon + 1} 0,"
                   f"{lon + 1} 1,{lon} 1,{lon} 0))')")
            km2 = con.execute(
                f"SELECT {_spheroid_area_m2_sql(box)} / 1e6").fetchone()[0]
            assert km2 == pytest.approx(12_308, rel=1e-3), f"lon {lon}: {km2}"
        con.close()

    @pytest.mark.timeout(30)
    def test_normal_features_pass_under_default_threshold(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            src = self._make_source(tmpdir)
            processor = H3VectorProcessor(
                input_url=src, output_url=f"{tmpdir}/out",
                h3_resolution=8, parent_resolutions=[0], chunk_size=500,
            )
            # Default threshold (~134M) is far above these features.
            out = processor._process_pass1(0)
            n = processor.con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{out}')"
            ).fetchone()[0]
            assert n == 2
            processor.con.close()

    def test_threshold_from_env(self, monkeypatch):
        monkeypatch.setenv("CNG_MAX_CELLS_PER_FEATURE", "12345")
        with tempfile.TemporaryDirectory() as tmpdir:
            src = self._make_source(tmpdir)
            processor = H3VectorProcessor(
                input_url=src, output_url=f"{tmpdir}/out", h3_resolution=8,
            )
            assert processor.max_cells_per_feature == 12345
            processor.con.close()


class TestAntimeridianCrossingFeature:
    """A polygon whose ring crosses the antimeridian has a > 180-deg planar
    longitude bbox, like a circumpolar band, but must not be band-split: H3
    already polyfills it the short way, while the split pieces covered the
    wrong-way ~359-deg region and the fill wrapped the globe (issue #241;
    before that it hung Pass 1, issue #167). The oversized-feature guard
    estimates such features by their short-way extent."""

    # 2 x 6 deg box straddling 180 at 51-57N.
    _CROSSER = 'POLYGON((179 51,-179 51,-179 57,179 57,179 51))'

    def _processor(self, tmpdir, wkt, resolution=10):
        con = setup_duckdb_connection()
        src = f"{tmpdir}/s.parquet"
        con.execute(
            f"COPY (SELECT 1 AS _cng_fid, ST_GeomFromText('{wkt}') AS geom) "
            f"TO '{src}' (FORMAT PARQUET)"
        )
        con.close()
        os.environ['AWS_ACCESS_KEY_ID'] = ''
        os.environ['AWS_SECRET_ACCESS_KEY'] = ''
        return H3VectorProcessor(
            input_url=src, output_url=tmpdir,
            h3_resolution=resolution, parent_resolutions=[0], chunk_size=10,
        )

    @staticmethod
    def _cells(con, wkt, res, rba=None):
        con.execute(f"CREATE OR REPLACE TABLE t AS SELECT 1 AS id, ST_GeomFromText('{wkt}') AS geom")
        sql = geom_to_h3_cells(con, "t", zoom=res, resolution_by_area=rba)
        return {r[0] for r in con.execute(
            f"SELECT DISTINCT UNNEST(h3id) FROM ({sql})").fetchall()}

    @pytest.mark.timeout(30)
    def test_crossing_ring_polyfills_the_short_way(self):
        """The crosser yields exactly H3's own short-way fill, not a band
        wrapping the globe (issue #241)."""
        con = setup_duckdb_connection()
        got = self._cells(con, self._CROSSER, 6)
        expected = set(con.execute(
            f"SELECT h3_polygon_wkt_to_cells('{self._CROSSER}', 6)").fetchone()[0])
        assert len(expected) > 1000
        assert got == expected
        con.close()

    @pytest.mark.timeout(30)
    def test_crossing_ring_variable_resolution(self):
        """The --resolution-by-area path leaves crossers to H3 too (issue #241)."""
        con = setup_duckdb_connection()
        got = self._cells(con, self._CROSSER, 8, rba=parse_resolution_by_area("100:6,3"))
        expected = set(con.execute(
            f"SELECT h3_polygon_wkt_to_cells('{self._CROSSER}', 6)").fetchone()[0])
        assert got == expected
        con.close()

    @pytest.mark.timeout(30)
    def test_sub_cell_crosser_falls_back_near_the_dateline(self):
        """A crosser smaller than a cell gets one cell at the feature, not at the
        planar wrong-way band's ST_PointOnSurface near 0 deg (issues #104, #241)."""
        con = setup_duckdb_connection()
        got = self._cells(con, 'POLYGON((179.99 52,-179.99 52,-179.99 52.01,179.99 52.01,179.99 52))', 4)
        assert len(got) == 1
        lng = con.execute(f"SELECT h3_cell_to_lng({next(iter(got))})").fetchone()[0]
        assert abs(lng) > 178
        con.close()

    @pytest.mark.timeout(30)
    def test_line_crossing_the_dateline(self):
        """A single planar line that jumps across 180 is indexed along its short
        way; its sliver buffer is a crosser too (issues #239, #241)."""
        con = setup_duckdb_connection()
        got = self._cells(con, 'LINESTRING(179.95 52, -179.95 52.02)', 8)
        assert 5 < len(got) < 20
        lngs = [r[0] for r in con.execute(
            f"SELECT h3_cell_to_lng(c) FROM (SELECT UNNEST({sorted(got)}::UBIGINT[]) c)").fetchall()]
        assert all(abs(x) > 179.5 for x in lngs)
        con.close()

    @pytest.mark.timeout(30)
    def test_huge_crosser_still_fails_fast(self):
        """A crosser genuinely too large for one cell array at this resolution is
        still refused up front, by its short-way size (issue #167)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            processor = self._processor(
                tmpdir, 'POLYGON((160 50,-150 50,-150 66,160 66,160 50))', resolution=12,
            )
            with pytest.raises(RuntimeError, match=r"too large to hex"):
                processor._process_pass1(0)
            processor.con.close()

    @pytest.mark.timeout(30)
    def test_crossing_ring_is_estimated_short_way(self):
        """The guard sizes the crosser by its ~2-deg short-way extent, so a fill
        of a few million cells is not rejected as a near-global one (issue #241)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            processor = self._processor(tmpdir, self._CROSSER, resolution=10)
            processor.max_cells_per_feature = 20_000_000
            con = processor.con
            con.execute(
                f"CREATE OR REPLACE VIEW chunk_table AS SELECT 1 AS _cng_fid, "
                f"ST_GeomFromText('{self._CROSSER}') AS geom"
            )
            processor._assert_no_oversized_feature("_cng_fid", 0)  # must not raise
            processor.max_cells_per_feature = 1_000_000
            with pytest.raises(RuntimeError, match=r"too large to hex"):
                processor._assert_no_oversized_feature("_cng_fid", 0)
            con.close()

    @pytest.mark.timeout(60)
    def test_clean_island_multipolygon_still_passes(self):
        """Separate small islands either side of the dateline have a >180° bbox
        span but tiny planar area — they must NOT be rejected (no false positive)
        and must polyfill to real cells."""
        with tempfile.TemporaryDirectory() as tmpdir:
            processor = self._processor(
                tmpdir,
                'MULTIPOLYGON(((179.8 51,179.9 51,179.9 51.1,179.8 51.1,179.8 51)),'
                '((-179.9 55,-179.8 55,-179.8 55.1,-179.9 55.1,-179.9 55)))',
                resolution=8,
            )
            out = processor._process_pass1(0)  # must not raise
            total = processor.con.execute(
                f"SELECT sum(len(h3id)) FROM read_parquet('{out}')"
            ).fetchone()[0]
            assert total is not None and total > 0
            processor.con.close()


class TestLongitudesBeyond180:
    """A feature that crosses 180 is sometimes written with continuous
    longitudes (179.7 then 180.3), as IBTrACS does, and a 0..360 source puts
    whole features east of 180. Vector hex filled only the part inside
    -180..180, or a single cell for a feature wholly beyond it (#372). Each
    case must give the cells of the same feature written in range."""

    PAIRS = {
        "line crossing east": ("LINESTRING (179.7 -12.9, 180.3 -13.4)",
                               "LINESTRING (179.7 -12.9, -179.7 -13.4)"),
        "line crossing west": ("LINESTRING (-179.7 -12.9, -180.3 -13.4)",
                               "LINESTRING (-179.7 -12.9, 179.7 -13.4)"),
        "line east of 180": ("LINESTRING (180.5 -13, 181 -13.4)",
                             "LINESTRING (-179.5 -13, -179 -13.4)"),
        "multiline": ("MULTILINESTRING ((179.7 -12.9, 180.3 -13.4), (10 10, 10.1 10.1))",
                      "MULTILINESTRING ((179.7 -12.9, -179.7 -13.4), (10 10, 10.1 10.1))"),
        "polygon crossing": ("POLYGON ((179.5 -13, 180.5 -13, 180.5 -12.5, 179.5 -12.5, 179.5 -13))",
                             "POLYGON ((179.5 -13, -179.5 -13, -179.5 -12.5, 179.5 -12.5, 179.5 -13))"),
        "polygon east of 180": ("POLYGON ((180.5 -13, 181 -13, 181 -12.5, 180.5 -12.5, 180.5 -13))",
                                "POLYGON ((-179.5 -13, -179 -13, -179 -12.5, -179.5 -12.5, -179.5 -13))"),
        "polygon in a 0..360 frame, two turns": (
            "POLYGON ((540.5 -13, 541 -13, 541 -12.5, 540.5 -12.5, 540.5 -13))",
            "POLYGON ((-179.5 -13, -179 -13, -179 -12.5, -179.5 -12.5, -179.5 -13))"),
        "point": ("POINT (180.3 -13.4)", "POINT (-179.7 -13.4)"),
    }

    @staticmethod
    def _cells(tmpdir, wkts, polyfill, crs=False):
        """{fid: set of res-7 cells} from the processor, as the CLI runs it."""
        con = setup_duckdb_connection()
        src = f"{tmpdir}/src.parquet"
        cast = "::GEOMETRY('OGC:CRS84')" if crs else ""
        rows = " UNION ALL ".join(
            f"SELECT {i}::BIGINT AS _cng_fid, ST_GeomFromText('{w}'){cast} AS geom"
            for i, w in enumerate(wkts))
        con.execute(f"COPY ({rows}) TO '{src}' (FORMAT PARQUET)")
        con.close()
        os.environ['AWS_ACCESS_KEY_ID'] = ''
        os.environ['AWS_SECRET_ACCESS_KEY'] = ''
        out = f"{tmpdir}/out"
        os.makedirs(out, exist_ok=True)
        p = H3VectorProcessor(input_url=src, output_url=out, h3_resolution=7,
                              parent_resolutions=[0], chunk_size=100, polyfill=polyfill)
        p.process_chunk(0)
        got = {}
        for fid, cell in p.con.execute(
                f"SELECT _cng_fid, h7 FROM read_parquet('{out}/chunk_000000.parquet')").fetchall():
            got.setdefault(fid, set()).add(cell)
        p.con.close()
        return got

    @pytest.mark.timeout(120)
    @pytest.mark.parametrize("polyfill", ["centre", "overlap"])
    def test_matches_the_feature_written_in_range(self, polyfill):
        names = list(self.PAIRS)
        with tempfile.TemporaryDirectory() as d1, tempfile.TemporaryDirectory() as d2:
            beyond = self._cells(d1, [self.PAIRS[n][0] for n in names], polyfill)
            inside = self._cells(d2, [self.PAIRS[n][1] for n in names], polyfill)
        for i, name in enumerate(names):
            assert beyond.get(i) == inside.get(i), name
            assert inside.get(i), name

    @pytest.mark.timeout(60)
    def test_crs_typed_geometry(self):
        """Convert writes GEOMETRY('OGC:CRS84') (#375); the cut must accept it."""
        wkts = self.PAIRS["line crossing east"]
        with tempfile.TemporaryDirectory() as d1, tempfile.TemporaryDirectory() as d2:
            beyond = self._cells(d1, [wkts[0]], "centre", crs=True)
            inside = self._cells(d2, [wkts[1]], "centre")
        assert beyond == inside and len(inside[0]) > 10

    @pytest.mark.timeout(60)
    def test_features_in_range_are_unchanged(self):
        """The cut applies only beyond +-180: a feature ending exactly on 180
        and an ordinary one come back as written."""
        from hexbuild.vector.h3_tiling import _wrap_lon_sql
        con = setup_duckdb_connection()
        for wkt in ["LINESTRING (179 0, 180 1)", "POLYGON ((0 0, 1 0, 1 1, 0 0))",
                    "MULTIPOLYGON (((179 0, 180 0, 180 1, 179 0)), ((-180 0, -179 0, -180 1, -180 0)))"]:
            got = con.execute(
                f"SELECT ST_AsText({_wrap_lon_sql(f'ST_GeomFromText({chr(39)}{wkt}{chr(39)})')})"
            ).fetchone()[0]
            assert got == con.execute(f"SELECT ST_AsText(ST_GeomFromText('{wkt}'))").fetchone()[0]
        con.close()

    @pytest.mark.timeout(60)
    def test_crossing_line_is_split_at_180(self):
        from hexbuild.vector.h3_tiling import _wrap_lon_sql
        con = setup_duckdb_connection()
        g = "ST_GeomFromText('LINESTRING (179.7 -12.9, 180.3 -13.4)')"
        kind, xmin, xmax, n = con.execute(
            f"SELECT ST_GeometryType(w), ST_XMin(w), ST_XMax(w), ST_NumGeometries(w) "
            f"FROM (SELECT {_wrap_lon_sql(g)} AS w)").fetchone()
        assert (kind, xmin, xmax, n) == ("MULTILINESTRING", -180, 180, 2)
        con.close()


class TestGeometryColumnResolution:
    """Issue #171: an unrelated attribute column named GEOMETRY/SHAPE/GEOM (e.g.
    a DOUBLE carried over from a source DBF) must not shadow the real geometry
    column and abort the hex job with an ST_GeometryType(DOUBLE) binder error."""

    @pytest.mark.timeout(30)
    def test_junk_geometry_named_attribute_does_not_shadow_real_geom(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            # A DOUBLE attribute literally named GEOMETRY sits *before* the real
            # geometry column `geom`, exactly as reported in issue #171.
            con.execute(f"""
                CREATE TABLE test_data AS
                SELECT
                    i AS _cng_fid,
                    3.14 AS "GEOMETRY",
                    ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))') AS geom
                FROM range(5) t(i)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()

            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''

            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                h3_resolution=8,
                parent_resolutions=[0],
                chunk_size=5,
            )

            # The geometry column must resolve to the real GEOMETRY-typed column.
            processor.con.execute(f"""
                CREATE OR REPLACE VIEW source_table AS
                SELECT * FROM read_parquet('{test_parquet}')
            """)
            assert processor._find_geometry_column('source_table') == 'geom'

            # And the full chunk must hex successfully rather than crash.
            output_file = processor.process_chunk(0)
            assert output_file is not None
            assert Path(output_file).exists()
            n = processor.con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{output_file}')"
            ).fetchone()[0]
            assert n > 0
            processor.con.close()


class TestAllNullGeometryChunk:
    """Issue #169: a chunk whose features are all null-geometry produces a
    zero-row intermediate and must be written as an empty partition instead of
    crashing the Pass-2 final COPY with 'No files found'."""

    @pytest.mark.timeout(30)
    def test_all_null_geometry_chunk_writes_empty_partition(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/mixed_null.parquet"
            # A real geoparquet: features 0-4 have geometry, features 5-9 are
            # null-geometry. The geom column keeps its GEOMETRY type (some rows are
            # non-null), and with chunk_size=5 the second chunk (offset 5) is an
            # all-null window — exactly the contiguous null block from issue #169.
            con.execute(f"""
                CREATE TABLE test_data AS
                SELECT
                    i AS _cng_fid,
                    CASE WHEN i < 5
                         THEN ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))')
                         ELSE CAST(NULL AS GEOMETRY)
                    END AS geom
                FROM range(10) t(i)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()

            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''

            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                h3_resolution=10,
                parent_resolutions=[9, 8, 0],
                chunk_size=5,
                intermediate_chunk_size=10,
            )

            # Chunk 1 is all null-geometry: must complete (not raise) and write an
            # empty, correctly-typed partition.
            output_file = processor.process_chunk(1)
            assert output_file is not None
            assert Path(output_file).exists()

            result = processor.con.execute(
                f"SELECT * FROM read_parquet('{output_file}')"
            ).fetchdf()
            assert len(result) == 0
            # Output schema is intact so repartition can still read the partition,
            # and matches the non-empty chunk-0 output.
            assert 'h10' in result.columns
            assert 'h0' in result.columns

            # The empty partition's schema must match a populated chunk's, so a
            # later repartition read_parquet('chunks/*') unions them cleanly.
            chunk0 = processor.process_chunk(0)
            cols0 = processor.con.execute(
                f"SELECT * FROM read_parquet('{chunk0}') LIMIT 0"
            ).fetchdf().columns.tolist()
            assert list(result.columns) == cols0
            processor.con.close()


class TestSwappedCoordinateDetection:
    """Test that swapped lat/lon coordinates are detected and raise an error."""

    @pytest.mark.timeout(60)
    def test_correct_coordinates_pass(self):
        """Polygons with correct (lon, lat) order should process without error."""
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            # Alpine County CA bbox in correct (lon, lat) order
            con.execute(f"""
                CREATE TABLE test_data AS
                SELECT
                    i as id,
                    ST_GeomFromText('POLYGON((-120.073331 38.32688, -119.542332 38.32688, -119.542332 38.933324, -120.073331 38.933324, -120.073331 38.32688))') as geom
                FROM range(3) t(i)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()

            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''

            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                h3_resolution=8,
                chunk_size=10,
            )
            output_file = processor.process_chunk(0)
            assert output_file is not None
            assert Path(output_file).exists()
            processor.con.close()

    @pytest.mark.timeout(60)
    def test_swapped_coordinates_raise_error(self):
        """Polygons with swapped (lat, lon) order should raise RuntimeError, not silently write 0 rows."""
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            # Alpine County CA bbox with swapped (lat, lon) order — longitudes in lat slot
            # are outside H3's valid lat range, so h3_polygon_wkt_to_cells returns []
            con.execute(f"""
                CREATE TABLE test_data AS
                SELECT
                    i as id,
                    ST_GeomFromText('POLYGON((38.32688 -120.073331, 38.933324 -120.073331, 38.933324 -119.542332, 38.32688 -119.542332, 38.32688 -120.073331))') as geom
                FROM range(3) t(i)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()

            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''

            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                h3_resolution=8,
                chunk_size=10,
            )
            with pytest.raises(RuntimeError, match="outside the valid latitude range"):
                processor.process_chunk(0)
            processor.con.close()

    @pytest.mark.timeout(60)
    def test_small_polygon_preserved_via_representative_point(self):
        """
        Polygons smaller than one H3 cell must NOT be dropped (issue #104,
        superseding the earlier #51 skip-with-warning behavior). The H3 polyfill
        returns no cells for a sub-cell polygon, so each feature falls back to
        the single cell containing its ST_PointOnSurface — every feature yields
        >= 1 row, and an all-sub-cell chunk still writes output (no Pass 2 crash).
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            # Three tiny polygons (~0.0001 km²) in correct (lon, lat) order.
            # At H3 resolution 8 (cell area ~0.74 km²) the polyfill is empty.
            con.execute(f"""
                CREATE TABLE test_data AS
                SELECT
                    i as id,
                    ST_GeomFromText('POLYGON((-122.4 37.8, -122.4001 37.8, -122.4001 37.8001, -122.4 37.8001, -122.4 37.8))') as geom
                FROM range(3) t(i)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()

            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''

            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=tmpdir,
                h3_resolution=8,
                chunk_size=10,
            )
            # Must not raise, and the all-sub-cell chunk must still produce output.
            output_file = processor.process_chunk(0)
            assert output_file is not None
            # Every sub-cell feature is preserved with exactly one fallback cell.
            n_rows, n_features = processor.con.execute(
                f"SELECT COUNT(*), COUNT(DISTINCT id) FROM read_parquet('{output_file}')"
            ).fetchone()
            processor.con.close()
            assert n_features == 3, "all three sub-cell features must survive"
            assert n_rows == 3, "each sub-cell feature maps to exactly one cell"


class TestRepartitionWithAttributeJoin:
    """Test repartition functionality with attribute join."""
    
    @pytest.mark.timeout(10)
    def test_id_column_preserved_in_chunks(self):
        """Test that ID column name is preserved in chunk output."""
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/test.parquet"
            
            # Create data with OBJECTID (common in Esri formats)
            con.execute(f"""
                CREATE TABLE test_data AS 
                SELECT 
                    ROW_NUMBER() OVER () as OBJECTID,
                    'feature' || ROW_NUMBER() OVER () as NAME,
                    ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))') as SHAPE
                FROM range(3)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()
            
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            
            # Create output directory
            chunks_dir = f"{tmpdir}/chunks"
            os.makedirs(chunks_dir, exist_ok=True)
            
            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=chunks_dir,
                h3_resolution=8,
                parent_resolutions=[0],
                chunk_size=5
            )
            processor.process_chunk(0)
            processor.con.close()
            
            # Verify chunk has OBJECTID, not renamed to fid
            con = setup_duckdb_connection()
            chunk_df = con.execute(f"SELECT * FROM read_parquet('{chunks_dir}/*.parquet') LIMIT 1").fetchdf()
            
            assert 'OBJECTID' in chunk_df.columns, f"OBJECTID not preserved! Columns: {chunk_df.columns}"
            assert 'h8' in chunk_df.columns
            assert 'h0' in chunk_df.columns
            assert 'NAME' not in chunk_df.columns  # Attributes should not be in sparse chunks
            con.close()
    
    @pytest.mark.timeout(10)
    def test_repartition_identifies_chunk_id_column(self):
        """Test that repartition correctly identifies ID column from chunks."""
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            
            # Create fake chunks with different ID column name
            chunks_dir = f"{tmpdir}/chunks"
            os.makedirs(chunks_dir, exist_ok=True)
            
            con.execute(f"""
                CREATE TABLE chunk_data AS 
                SELECT 
                    1 as MyID,
                    613196575302221823::UBIGINT as h10,
                    613196575302221823::UBIGINT as h9,
                    613196575302221823::UBIGINT as h8,
                    577199624117288959 as h0
            """)
            con.execute(f"COPY chunk_data TO '{chunks_dir}/chunk_000000.parquet' (FORMAT PARQUET)")
            
            # Read back and verify ID detection logic
            chunk_cols = [row[0] for row in con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{chunks_dir}/*.parquet')"
            ).fetchall()]
            
            # Find ID column (non-h3 column)
            chunk_id_col = None
            for col in chunk_cols:
                if not col.startswith('h') or not col[1:].isdigit():
                    chunk_id_col = col
                    break
            
            assert chunk_id_col == 'MyID', f"Expected MyID, got {chunk_id_col}"
            con.close()
    
    @pytest.mark.timeout(15)
    def test_end_to_end_with_attribute_join(self):
        """Test complete workflow: process chunks → repartition with attribute join."""
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/source.parquet"
            
            # Create source data with FID
            con.execute(f"""
                CREATE TABLE test_data AS 
                SELECT 
                    ROW_NUMBER() OVER () as FID,
                    'feature' || ROW_NUMBER() OVER () as NAME,
                    'Type' || (ROW_NUMBER() OVER () % 2) as TYPE,
                    ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))') as geom
                FROM range(5)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()
            
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            
            # Step 1: Process with H3VectorProcessor
            chunks_dir = f"{tmpdir}/chunks"
            os.makedirs(chunks_dir, exist_ok=True)
            
            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=chunks_dir,
                h3_resolution=8,
                parent_resolutions=[0],
                chunk_size=5
            )
            processor.process_chunk(0)
            processor.con.close()
            
            # Step 2: Repartition with attribute join
            repartition_by_h0(
                chunks_dir=chunks_dir,
                output_dir=f"{tmpdir}/output",
                source_parquet=test_parquet,
                cleanup=False
            )
            
            # Step 3: Verify output has ID and all attributes
            con = setup_duckdb_connection()
            output_df = con.execute(f"SELECT * FROM read_parquet('{tmpdir}/output/**/*.parquet') LIMIT 1").fetchdf()
            
            assert 'FID' in output_df.columns, f"FID not in output! Columns: {output_df.columns}"
            assert 'NAME' in output_df.columns, f"NAME not in output! Columns: {output_df.columns}"
            assert 'TYPE' in output_df.columns, f"TYPE not in output! Columns: {output_df.columns}"
            assert 'h8' in output_df.columns
            assert 'h0' in output_df.columns
            assert 'geom' not in output_df.columns  # Geometry should be excluded
            
            # Verify we have multiple rows (exploded by h3)
            total_rows = con.execute(f"SELECT COUNT(*) FROM read_parquet('{tmpdir}/output/**/*.parquet')").fetchone()[0]
            assert total_rows > 5, f"Expected more than 5 rows after h3 explosion, got {total_rows}"
            
            con.close()
    
    @pytest.mark.timeout(15)
    def test_repartition_without_source_parquet(self):
        """Test repartition works without source parquet (no attribute join)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            
            # Create fake chunks directory
            chunks_dir = f"{tmpdir}/chunks"
            os.makedirs(chunks_dir, exist_ok=True)
            
            con.execute(f"""
                CREATE TABLE chunk_data AS 
                SELECT 
                    i as fid,
                    (613196575302221823 + i)::UBIGINT as h10,
                    613196575302221823::UBIGINT as h9,
                    613196575302221823::UBIGINT as h8,
                    577199624117288959 as h0
                FROM range(10) t(i)
            """)
            con.execute(f"COPY chunk_data TO '{chunks_dir}/chunk_000000.parquet' (FORMAT PARQUET)")
            con.close()
            
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            
            # Repartition without source parquet
            repartition_by_h0(
                chunks_dir=chunks_dir,
                output_dir=f"{tmpdir}/output",
                source_parquet=None,
                cleanup=False
            )
            
            # Verify output exists and has expected structure
            con = setup_duckdb_connection()
            output_df = con.execute(f"SELECT * FROM read_parquet('{tmpdir}/output/**/*.parquet')").fetchdf()
            
            assert 'fid' in output_df.columns
            assert 'h10' in output_df.columns
            assert 'h0' in output_df.columns
            assert len(output_df) == 10
            
            con.close()

    @pytest.mark.timeout(15)
    def test_repartition_orders_by_cng_fid_within_partition(self):
        """Rows within each h0 partition are sorted by _cng_fid (issue #103),
        then by the finest H3 cell (issue #276).

        The intra-partition ORDER BY tightens row-group [min,max] zonemaps so a
        `WHERE _cng_fid IN (...)` can prune. We assert the physical row order is
        non-decreasing in (_cng_fid, h10) even when the chunk input is shuffled.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            chunks_dir = f"{tmpdir}/chunks"
            os.makedirs(chunks_dir, exist_ok=True)

            # Single h0 partition; _cng_fid deliberately out of order, multiple
            # rows per fid (the hex explosion) so ordering is observable.
            con.execute(f"""
                CREATE TABLE chunk_data AS
                SELECT
                    _cng_fid,
                    (613196575302221823 + 100 - row_number() OVER ())::UBIGINT as h10,
                    613196575302221823::UBIGINT as h8,
                    577199624117288959 as h0
                FROM (VALUES (5),(1),(3),(1),(5),(2),(3)) t(_cng_fid)
            """)
            con.execute(f"COPY chunk_data TO '{chunks_dir}/chunk_000000.parquet' (FORMAT PARQUET)")
            con.close()

            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''

            repartition_by_h0(
                chunks_dir=chunks_dir,
                output_dir=f"{tmpdir}/output",
                source_parquet=None,
                cleanup=False,
            )

            con = setup_duckdb_connection()
            part = f"{tmpdir}/output/h0=577199624117288959/data_0.parquet"
            # Read in physical (file) order — no ORDER BY in the query.
            rows = con.execute(
                f"SELECT _cng_fid, h10 FROM read_parquet('{part}')"
            ).fetchall()
            con.close()

            assert rows == sorted(rows), f"rows not ordered by (_cng_fid, h10): {rows}"

    @pytest.mark.timeout(15)
    def test_repartition_with_mixed_case_columns(self):
        """Test that mixed case ID columns are handled correctly."""
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            test_parquet = f"{tmpdir}/source.parquet"
            
            # Create source with mixed case ObjectID - use POLYGON not POINT
            con.execute(f"""
                CREATE TABLE test_data AS 
                SELECT 
                    ROW_NUMBER() OVER () as ObjectID,
                    'name' || ROW_NUMBER() OVER () as Name,
                    ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))') as Geometry
                FROM range(3)
            """)
            con.execute(f"COPY test_data TO '{test_parquet}' (FORMAT PARQUET)")
            con.close()
            
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            
            # Process chunks
            chunks_dir = f"{tmpdir}/chunks"
            os.makedirs(chunks_dir, exist_ok=True)
            
            processor = H3VectorProcessor(
                input_url=test_parquet,
                output_url=chunks_dir,
                h3_resolution=8,
                parent_resolutions=[0],
                chunk_size=5
            )
            processor.process_chunk(0)
            processor.con.close()
            
            # Verify chunks have mixed case column
            con = setup_duckdb_connection()
            chunk_df = con.execute(f"SELECT * FROM read_parquet('{chunks_dir}/*.parquet') LIMIT 1").fetchdf()
            assert 'ObjectID' in chunk_df.columns, f"ObjectID not preserved in chunks! Columns: {chunk_df.columns}"
            
            # Test attribute join manually (since full repartition has issues with local paths)
            desc = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{test_parquet}')").fetchdf()
            source_cols = [c for c in desc['column_name'].tolist() if c != 'Geometry']

            quoted = ', '.join(f'"{c}"' for c in source_cols)
            con.execute(f"CREATE OR REPLACE VIEW _source_attrs AS SELECT {quoted} FROM read_parquet('{test_parquet}')")
            result_df = con.execute(
                f"SELECT s.*, c.* EXCLUDE (\"ObjectID\") FROM read_parquet('{chunks_dir}/*.parquet') c"
                f" INNER JOIN _source_attrs s ON c.\"ObjectID\" = s.\"ObjectID\""
            ).fetchdf()
            
            assert 'ObjectID' in result_df.columns, f"ObjectID not in joined result! Columns: {result_df.columns}"
            assert 'Name' in result_df.columns, f"Name not in joined result! Columns: {result_df.columns}"
            assert 'h8' in result_df.columns
            assert len(result_df) > 0

            con.close()

    @pytest.mark.timeout(10)
    def test_repartition_raises_on_empty_chunks_dir(self):
        """repartition_by_h0 should raise a clear RuntimeError when chunks dir has no parquet files (issue #10)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            empty_chunks_dir = f"{tmpdir}/empty_chunks"
            os.makedirs(empty_chunks_dir)
            output_dir = f"{tmpdir}/output"

            with pytest.raises(RuntimeError, match="No parquet files found"):
                repartition_by_h0(
                    chunks_dir=empty_chunks_dir,
                    output_dir=output_dir,
                    cleanup=False,
                )

    @pytest.mark.timeout(30)
    def test_repartition_raises_on_empty_chunk_output(self):
        """repartition_by_h0 should raise a clear RuntimeError when chunks exist but write no rows (issue #10)."""
        import duckdb as _duckdb
        with tempfile.TemporaryDirectory() as tmpdir:
            chunks_dir = f"{tmpdir}/chunks"
            os.makedirs(chunks_dir)
            output_dir = f"{tmpdir}/output"

            # Write a parquet chunk with zero rows (schema only)
            _con = _duckdb.connect()
            _con.execute(
                f"COPY (SELECT 1 AS _cng_fid, 0 AS h10, 0 AS h0 WHERE false) "
                f"TO '{chunks_dir}/chunk.parquet' (FORMAT PARQUET)"
            )
            _con.close()

            with pytest.raises(RuntimeError, match="empty"):
                repartition_by_h0(
                    chunks_dir=chunks_dir,
                    output_dir=output_dir,
                    cleanup=False,
                )


class TestRepartitionCompletenessGuard:
    """Issue #170: repartition must hard-fail when the hex output is missing
    source features (silent truncation from an under-sized k8s indexed Job),
    while tolerating null-geometry features that legitimately produce no cells."""

    def _make_source(self, tmpdir, n=10, null_from=None):
        """Source parquet of n features; features with fid >= null_from (if set)
        get a NULL geometry."""
        con = setup_duckdb_connection()
        src = f"{tmpdir}/source.parquet"
        null_pred = f"i >= {null_from}" if null_from is not None else "false"
        con.execute(f"""
            CREATE TABLE test_data AS
            SELECT
                i AS _cng_fid,
                CASE WHEN {null_pred}
                     THEN CAST(NULL AS GEOMETRY)
                     ELSE ST_GeomFromText('POLYGON((-122.5 37.7, -122.4 37.7, -122.4 37.8, -122.5 37.8, -122.5 37.7))')
                END AS geom
            FROM range({n}) t(i)
        """)
        con.execute(f"COPY test_data TO '{src}' (FORMAT PARQUET)")
        con.close()
        return src

    def _hex_chunks(self, src, chunks_dir, chunk_ids, chunk_size=5):
        os.makedirs(chunks_dir, exist_ok=True)
        processor = H3VectorProcessor(
            input_url=src, output_url=chunks_dir,
            h3_resolution=8, parent_resolutions=[0], chunk_size=chunk_size,
        )
        for cid in chunk_ids:
            processor.process_chunk(cid)
        processor.con.close()

    @pytest.mark.timeout(30)
    def test_truncated_hex_output_raises(self):
        """Only the first chunk was hexed (5 of 10 features) → hard-fail."""
        with tempfile.TemporaryDirectory() as tmpdir:
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            src = self._make_source(tmpdir, n=10)
            chunks_dir = f"{tmpdir}/chunks"
            self._hex_chunks(src, chunks_dir, chunk_ids=[0], chunk_size=5)

            with pytest.raises(RuntimeError, match=r"incomplete: 5 of 10") as exc:
                repartition_by_h0(
                    chunks_dir=chunks_dir,
                    output_dir=f"{tmpdir}/output",
                    source_parquet=src,
                    cleanup=False,
                )
            # A failed hex index is the likeliest cause, so it is named first (#258).
            msg = str(exc.value)
            assert msg.index("failedIndexes") < msg.index("#170")

    @pytest.mark.timeout(30)
    def test_complete_hex_output_passes(self):
        """All chunks hexed (10 of 10 features) → repartition succeeds."""
        with tempfile.TemporaryDirectory() as tmpdir:
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            src = self._make_source(tmpdir, n=10)
            chunks_dir = f"{tmpdir}/chunks"
            self._hex_chunks(src, chunks_dir, chunk_ids=[0, 1], chunk_size=5)

            repartition_by_h0(
                chunks_dir=chunks_dir,
                output_dir=f"{tmpdir}/output",
                source_parquet=src,
                cleanup=False,
            )
            con = setup_duckdb_connection()
            n = con.execute(
                f"SELECT COUNT(DISTINCT _cng_fid) FROM read_parquet('{tmpdir}/output/**/*.parquet')"
            ).fetchone()[0]
            con.close()
            assert n == 10

    @pytest.mark.timeout(30)
    def test_null_geometry_features_excluded_from_count(self):
        """Features 5-9 are null-geometry (never hexable). Hexing only chunk 0
        still covers all 5 non-null features → passes, not a false truncation."""
        with tempfile.TemporaryDirectory() as tmpdir:
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            src = self._make_source(tmpdir, n=10, null_from=5)
            chunks_dir = f"{tmpdir}/chunks"
            # Hex both chunks; chunk 1 is all-null and writes an empty partition.
            self._hex_chunks(src, chunks_dir, chunk_ids=[0, 1], chunk_size=5)

            repartition_by_h0(
                chunks_dir=chunks_dir,
                output_dir=f"{tmpdir}/output",
                source_parquet=src,
                cleanup=False,
            )
            con = setup_duckdb_connection()
            n = con.execute(
                f"SELECT COUNT(DISTINCT _cng_fid) FROM read_parquet('{tmpdir}/output/**/*.parquet')"
            ).fetchone()[0]
            con.close()
            assert n == 5  # only the non-null-geometry features

    @pytest.mark.timeout(30)
    def test_skip_env_var_bypasses_guard(self, monkeypatch):
        """CNG_SKIP_COMPLETENESS_CHECK=1 lets a truncated build through."""
        with tempfile.TemporaryDirectory() as tmpdir:
            os.environ['AWS_ACCESS_KEY_ID'] = ''
            os.environ['AWS_SECRET_ACCESS_KEY'] = ''
            monkeypatch.setenv('CNG_SKIP_COMPLETENESS_CHECK', '1')
            src = self._make_source(tmpdir, n=10)
            chunks_dir = f"{tmpdir}/chunks"
            self._hex_chunks(src, chunks_dir, chunk_ids=[0], chunk_size=5)

            repartition_by_h0(
                chunks_dir=chunks_dir,
                output_dir=f"{tmpdir}/output",
                source_parquet=src,
                cleanup=False,
            )  # must not raise
            assert Path(f"{tmpdir}/output").exists()


class TestParseResolutionByArea:
    """Issue #98: parsing the --resolution-by-area spec into sorted bins."""

    def test_valid_spec_sorts_and_appends_catchall(self):
        # Intentionally out of order to confirm threshold sorting.
        bins = parse_resolution_by_area("600:6,12:8,5")
        assert bins == [(12.0, 8), (600.0, 6), (None, 5)]

    def test_single_catchall_only(self):
        assert parse_resolution_by_area("7") == [(None, 7)]

    def test_missing_catchall_raises(self):
        with pytest.raises(ValueError, match="catch-all"):
            parse_resolution_by_area("12:8,600:6")

    def test_multiple_catchalls_raise(self):
        with pytest.raises(ValueError, match="more than one catch-all"):
            parse_resolution_by_area("12:8,5,3")

    def test_empty_spec_raises(self):
        with pytest.raises(ValueError, match="Empty"):
            parse_resolution_by_area("")

    def test_non_numeric_bin_raises(self):
        with pytest.raises(ValueError, match="Invalid"):
            parse_resolution_by_area("12:8,9:bad,5")

    def test_resolution_out_of_range_raises(self):
        with pytest.raises(ValueError, match="out of range"):
            parse_resolution_by_area("12:99,5")

    def test_duplicate_threshold_raises(self):
        with pytest.raises(ValueError, match="duplicate threshold"):
            parse_resolution_by_area("12:8,12:6,5")


class TestResolutionByArea:
    """Issue #98: variable-resolution (size-stratified) H3 polyfill.

    Each feature is hexed at the native resolution its planar ST_Area maps to;
    output carries a union schema (finer columns NULL in coarser tiers) plus a
    native_res column, with the coarsest native resolution acting as a common
    floor present in every row.
    """

    # area 0.0001 deg² -> res 8; area 100 -> res 6; area 2250 -> res 5
    _SPEC = "1:8,600:6,5"
    _PARENTS = [7, 6, 5, 4, 0]

    def _make_source(self, tmpdir):
        src = f"{tmpdir}/polys.parquet"
        con = setup_duckdb_connection()
        con.execute(f"""
            COPY (SELECT * FROM (VALUES
                (1, 'small',  ST_GeomFromText('POLYGON((0 0,0 0.01,0.01 0.01,0.01 0,0 0))')),
                (2, 'medium', ST_GeomFromText('POLYGON((10 10,10 20,20 20,20 10,10 10))')),
                (3, 'large',  ST_GeomFromText('POLYGON((40 0,40 45,90 45,90 0,40 0))'))
            ) AS v(_cng_fid, name, geometry))
            TO '{src}' (FORMAT PARQUET)
        """)
        con.close()
        return src

    @pytest.mark.timeout(15)
    def test_geom_to_h3_cells_assigns_native_res(self):
        """A tiny polygon is hexed fine (res 8); a huge one coarse (res 5)."""
        con = setup_duckdb_connection()
        con.execute("""
            CREATE TABLE polys AS
            SELECT * FROM (VALUES
                (1, ST_GeomFromText('POLYGON((0 0,0 0.01,0.01 0.01,0.01 0,0 0))')),
                (3, ST_GeomFromText('POLYGON((40 0,40 45,90 45,90 0,40 0))'))
            ) AS v(_cng_fid, geom)
        """)
        bins = parse_resolution_by_area(self._SPEC)
        sql = geom_to_h3_cells(con, "polys", keep_cols=['_cng_fid'], resolution_by_area=bins)
        rows = con.execute(f"""
            SELECT _cng_fid, native_res,
                   h3_get_resolution(h3id[1]) AS cell_res
            FROM ({sql}) ORDER BY _cng_fid
        """).fetchall()
        con.close()
        by_fid = {r[0]: (r[1], r[2]) for r in rows}
        assert by_fid[1] == (8, 8), "tiny polygon should be native res 8"
        assert by_fid[3] == (5, 5), "huge polygon should be native res 5"

    @pytest.mark.timeout(60)
    def test_processor_emits_union_schema_and_native_res(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            src = self._make_source(tmpdir)
            out = f"{tmpdir}/chunks"
            os.makedirs(out)
            processor = H3VectorProcessor(
                input_url=src, output_url=out,
                parent_resolutions=self._PARENTS, chunk_size=10,
                intermediate_chunk_size=5,
                resolution_by_area=parse_resolution_by_area(self._SPEC),
            )
            # finest bin resolution stands in for h3_resolution
            assert processor.h3_resolution == 8
            chunk_file = processor.process_chunk(0)
            con = processor.con

            cols = [d[0] for d in con.execute(
                f"SELECT * FROM read_parquet('{chunk_file}') LIMIT 0").description]
            assert cols == ['_cng_fid', 'native_res', 'h8', 'h7', 'h6', 'h5', 'h4', 'h0']

            # native_res per feature
            native = dict(con.execute(
                f"SELECT DISTINCT _cng_fid, native_res FROM read_parquet('{chunk_file}')"
            ).fetchall())
            assert native == {1: 8, 2: 6, 3: 5}

            # coarse-tier rows have NULL finer columns; common floor never NULL
            nulls = con.execute(f"""
                SELECT
                    COUNT(*) FILTER (WHERE native_res = 5 AND h8 IS NOT NULL),
                    COUNT(*) FILTER (WHERE native_res = 5 AND h6 IS NOT NULL),
                    COUNT(*) FILTER (WHERE native_res = 6 AND h7 IS NOT NULL),
                    COUNT(*) FILTER (WHERE h5 IS NULL),
                    COUNT(*) FILTER (WHERE h0 IS NULL)
                FROM read_parquet('{chunk_file}')
            """).fetchone()
            assert nulls == (0, 0, 0, 0, 0), (
                "coarse tiers must NULL their finer columns; the common floor (h5) "
                "and partition column (h0) must be non-null in every row"
            )

            # the native cell column equals native_res's resolution for every row
            bad = con.execute(f"""
                SELECT COUNT(*) FROM read_parquet('{chunk_file}')
                WHERE h3_get_resolution(
                    CASE native_res WHEN 8 THEN h8 WHEN 6 THEN h6 WHEN 5 THEN h5 END
                ) <> native_res
            """).fetchone()[0]
            assert bad == 0

            # all physical h{N>=1} columns are UBIGINT (issue #102)
            assert_h3_columns_unsigned(
                lambda q: con.execute(q).fetchall(), chunk_file)
            processor.con.close()

    def test_missing_h0_partition_column_raises(self):
        """By-area output must carry h0 (the hive partition key); omitting 0 from
        --parent-resolutions fails fast with a clear error."""
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(ValueError, match="h0 partition column"):
                H3VectorProcessor(
                    input_url=f"{tmpdir}/x.parquet", output_url=tmpdir,
                    parent_resolutions=[7, 6, 5],  # no 0
                    resolution_by_area=parse_resolution_by_area(self._SPEC),
                )

    @pytest.mark.timeout(60)
    def test_parent_finer_than_finest_native_is_dropped(self):
        """A parent resolution finer than the finest native bin would be an
        all-NULL column, so it is not emitted (matches the fixed-res path)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src = self._make_source(tmpdir)
            out = f"{tmpdir}/chunks"
            os.makedirs(out)
            processor = H3VectorProcessor(
                input_url=src, output_url=out,
                parent_resolutions=[9, 8, 0],  # 9 > finest native (8)
                chunk_size=10, intermediate_chunk_size=5,
                resolution_by_area=parse_resolution_by_area(self._SPEC),
            )
            chunk_file = processor.process_chunk(0)
            cols = [d[0] for d in processor.con.execute(
                f"SELECT * FROM read_parquet('{chunk_file}') LIMIT 0").description]
            assert 'h9' not in cols, "all-null h9 (finer than finest native) must be dropped"
            # attributes (name) are rejoined later in repartition, not in the chunk
            assert cols == ['_cng_fid', 'native_res', 'h8', 'h6', 'h5', 'h0']
            processor.con.close()

    @pytest.mark.timeout(60)
    def test_oversized_feature_backs_off_to_native_res(self):
        """A feature that would exceed the #107 limit at the finest resolution
        passes when its area assigns it a coarse native resolution."""
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            src = f"{tmpdir}/big.parquet"
            con.execute(f"""
                COPY (SELECT 3 AS _cng_fid,
                             ST_GeomFromText('POLYGON((40 0,40 45,90 45,90 0,40 0))') AS geom)
                TO '{src}' (FORMAT PARQUET)
            """)
            con.close()

            # Fixed res 8: estimate far exceeds the (lowered) limit -> raises.
            fixed = H3VectorProcessor(
                input_url=src, output_url=f"{tmpdir}/o1",
                h3_resolution=8, parent_resolutions=[0], chunk_size=10,
            )
            fixed.max_cells_per_feature = 1_000_000
            with pytest.raises(RuntimeError, match=r"_cng_fid=3 is too large.*resolution 8"):
                fixed._process_pass1(0)
            fixed.con.close()

            # By-area assigns res 5: estimate is well under the same limit -> passes.
            os.makedirs(f"{tmpdir}/o2")
            byarea = H3VectorProcessor(
                input_url=src, output_url=f"{tmpdir}/o2",
                parent_resolutions=[5, 4, 0], chunk_size=10, intermediate_chunk_size=5,
                resolution_by_area=parse_resolution_by_area(self._SPEC),
            )
            byarea.max_cells_per_feature = 1_000_000
            chunk_file = byarea.process_chunk(0)
            assert chunk_file is not None
            n = byarea.con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{chunk_file}')").fetchone()[0]
            assert n > 0
            byarea.con.close()




class TestVectorDuckDBMemoryLimit:
    """Issue #255: vector hex pods bound DuckDB to the pod, not the node."""

    @pytest.mark.timeout(30)
    def test_connection_honours_a_kubernetes_spelled_limit(self, monkeypatch):
        monkeypatch.setenv("DUCKDB_MEMORY_LIMIT", "2Gi")  # the k8s spelling
        con = setup_duckdb_connection()
        got = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        con.execute("SET memory_limit='2GiB'")
        want = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        con.close()
        assert got == want

    @pytest.mark.timeout(30)
    def test_unset_leaves_duckdb_default(self, monkeypatch):
        monkeypatch.delenv("DUCKDB_MEMORY_LIMIT", raising=False)
        con = setup_duckdb_connection()
        default = duckdb.connect().execute(
            "SELECT current_setting('memory_limit')").fetchone()[0]
        got = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        con.close()
        assert got == default

    @pytest.mark.timeout(10)
    def test_hex_job_emits_85_percent_of_the_pod(self, mocker):
        import yaml
        from pathlib import Path
        from hexbuild.k8s.workflows import generate_dataset_workflow
        mocker.patch('hexbuild.k8s.workflows._count_source_features',
                     return_value=5000)
        with tempfile.TemporaryDirectory() as tmpdir:
            generate_dataset_workflow(
                dataset_name="mem", source_urls="https://example.com/x.gdb",
                bucket="b", output_dir=tmpdir, h3_resolution=8, hex_memory="16Gi",
            )
            job = yaml.safe_load((Path(tmpdir) / "mem-hex.yaml").read_text())
        c = job["spec"]["template"]["spec"]["containers"][0]
        env = {e["name"]: e.get("value") for e in c["env"]}
        assert env["DUCKDB_MEMORY_LIMIT"] == "13GiB"
        assert c["resources"]["limits"]["memory"] == "16Gi"


def _jagged_ring(cx, cy, r, n, seed):
    """WKT coordinates of a closed, simple, star-shaped ring with a rough edge."""
    import math
    import random
    rng = random.Random(seed)
    pts = []
    for k in range(n):
        t = 2 * math.pi * k / n
        a = r * (0.7 + 0.3 * rng.random())
        pts.append(f"{cx + a * math.cos(t):.9f} {cy + a * math.sin(t):.9f}")
    return ", ".join(pts + pts[:1])


class TestPolygonPieces:
    """Issue #125: a large polygon part is cut into pieces that H3 fills one by
    one. With center containment the pieces' fills partition the whole fill, so
    the output must be exactly the cells of filling the part whole."""

    _HOLED = (f"POLYGON(({_jagged_ring(10, 45, 2.0, 600, 1)}), "
              f"(10.3 45.3, 9.7 45.3, 9.7 44.7, 10.3 44.7, 10.3 45.3))")
    # Crosses the antimeridian; H3 fills it the short way, 170E..170W.
    _CROSSER = ("POLYGON((170 50, 175 49.5, 180 50.5, -175 49.5, -170 50, "
                "-170.5 55, -170 60, -175 60.5, 180 59.5, 175 60.5, 170 60, "
                "170.5 55, 170 50))")

    def _cells(self, monkeypatch, wkt, res, max_cells=None, max_work=None):
        """(rows the polyfill emits, their cells, H3's fill of the whole part)."""
        from hexbuild.vector import h3_tiling
        if max_cells is not None:
            monkeypatch.setattr(h3_tiling, "_PIECE_MAX_CELLS", max_cells)
        if max_work is not None:
            monkeypatch.setattr(h3_tiling, "_PIECE_MAX_WORK", max_work)
        con = setup_duckdb_connection()
        con.execute(f"CREATE TABLE t AS SELECT 1 AS id, ST_GeomFromText('{wkt}') AS geom")
        sql = geom_to_h3_cells(con, "t", zoom=res, keep_cols=["id"])
        rows = con.execute(f"SELECT h3id FROM ({sql})").fetchall()
        whole = con.execute(
            f"SELECT h3_polygon_wkb_to_cells(ST_AsWKB(geom), {res}) FROM t").fetchone()[0]
        con.close()
        cells = [c for (lst,) in rows for c in lst]
        return len(rows), cells, set(whole)

    @pytest.mark.timeout(120)
    def test_pieces_fill_exactly_the_whole_polygon(self, monkeypatch):
        n_rows, cells, whole = self._cells(monkeypatch, self._HOLED, 8, max_cells=5_000)
        assert n_rows > 10, "the polygon should have been cut"
        assert len(cells) == len(set(cells)), "pieces must not overlap"
        assert set(cells) == whole

    @pytest.mark.timeout(120)
    def test_vertex_budget_cuts_a_complex_polygon(self, monkeypatch):
        """Few cells but many vertices is still costly to fill as one piece."""
        n_rows, cells, whole = self._cells(monkeypatch, self._HOLED, 6, max_work=1_000_000)
        assert len(whole) < 5_000
        assert n_rows > 1
        assert set(cells) == whole

    @pytest.mark.timeout(60)
    def test_small_polygon_is_filled_whole(self):
        n_rows, cells, whole = self._cells(None, self._HOLED, 6)
        assert n_rows == 1
        assert set(cells) == whole

    @pytest.mark.timeout(120)
    def test_antimeridian_crosser_is_cut_the_short_way(self, monkeypatch):
        n_rows, cells, whole = self._cells(monkeypatch, self._CROSSER, 6, max_cells=500)
        assert n_rows > 2
        assert set(cells) == whole
        con = setup_duckdb_connection()
        lons = [con.execute(f"SELECT h3_cell_to_lng({c})").fetchone()[0] for c in cells[:200]]
        con.close()
        assert all(abs(x) >= 169 for x in lons), "cells must lie near the antimeridian"

    @pytest.mark.timeout(60)
    def test_invalid_polygon_is_filled_whole(self, monkeypatch):
        """Clipping an invalid polygon can throw, so it is not cut."""
        bowtie = "POLYGON((0 0, 3 3, 3 0, 0 3, 0 0))"
        n_rows, cells, whole = self._cells(monkeypatch, bowtie, 7, max_cells=100)
        assert n_rows == 1
        assert set(cells) == whole

    @pytest.mark.timeout(180)
    @pytest.mark.parametrize("by_area", [False, True])
    def test_chunk_output_is_unchanged_by_cutting(self, monkeypatch, by_area):
        """End to end through both passes: same rows, no duplicates, and the
        sub-cell fallback (#104) still applies to a small feature."""
        from hexbuild.vector import h3_tiling
        with tempfile.TemporaryDirectory() as tmpdir:
            src = f"{tmpdir}/src.parquet"
            con = setup_duckdb_connection()
            con.execute(f"""
                COPY (
                    SELECT 1 AS _cng_fid, ST_GeomFromText('{self._HOLED}') AS geom
                    UNION ALL
                    SELECT 2, ST_GeomFromText('POLYGON((20 20, 20.0001 20, 20.0001 20.0001, 20 20.0001, 20 20))')
                ) TO '{src}' (FORMAT PARQUET)
            """)
            con.close()

            def run(out, max_cells):
                monkeypatch.setattr(h3_tiling, "_PIECE_MAX_CELLS", max_cells)
                os.makedirs(out)
                kwargs = dict(resolution_by_area=parse_resolution_by_area("100:7,6"),
                              parent_resolutions=[5, 0]) if by_area else \
                    dict(h3_resolution=7, parent_resolutions=[5, 0])
                p = H3VectorProcessor(input_url=src, output_url=out, chunk_size=10,
                                      intermediate_chunk_size=3, **kwargs)
                f = p.process_chunk(0)
                rows = p.con.execute(
                    f"SELECT * FROM read_parquet('{f}') ORDER BY ALL").fetchall()
                p.con.close()
                return rows

            whole = run(f"{tmpdir}/whole", 10**12)
            cut = run(f"{tmpdir}/cut", 500)
            assert cut == whole
            assert len(cut) == len(set(cut))
            assert sum(1 for r in cut if r[0] == 2) == 1


class TestPass1RowGroups:
    """Issue #329: pass 1 wrote all of a chunk's cell lists in one parquet page
    when the row group was not cut first, and a page over 2 GB failed. The row
    group is now bounded in bytes. Shrinking the bound makes a small fixture
    take the path a multi-GB chunk does."""

    @pytest.mark.timeout(120)
    def test_cell_lists_span_row_groups_and_all_reach_pass_2(self, monkeypatch, tmp_path):
        monkeypatch.setenv('AWS_ACCESS_KEY_ID', '')
        monkeypatch.setenv('AWS_SECRET_ACCESS_KEY', '')
        from hexbuild.vector import h3_tiling
        monkeypatch.setattr(h3_tiling, "_PIECE_MAX_CELLS", 1_000)
        monkeypatch.setattr(h3_tiling, "_PASS1_ROW_GROUP_BYTES", "64KB")
        box = "POLYGON((10 44, 11 44, 11 45, 10 45, 10 44))"
        src = tmp_path / "in.parquet"
        con = setup_duckdb_connection()
        con.execute(f"""COPY (SELECT i::INTEGER AS id, ST_GeomFromText('{box}') AS geom
                        FROM range(3) t(i)) TO '{src}' (FORMAT PARQUET)""")
        whole = set(con.execute(
            f"SELECT h3_polygon_wkb_to_cells(ST_AsWKB(ST_GeomFromText('{box}')), 8)").fetchone()[0])
        con.close()
        out = tmp_path / "out"
        out.mkdir()
        processor = H3VectorProcessor(
            input_url=str(src), output_url=str(out), h3_resolution=8,
            parent_resolutions=[0], chunk_size=3, intermediate_chunk_size=4)
        intermediate = processor._process_pass1(0)
        try:
            groups, biggest = processor.con.execute(
                f"SELECT count(DISTINCT row_group_id), max(total_uncompressed_size) "
                f"FROM parquet_metadata('{intermediate}') WHERE path_in_schema LIKE 'h3id%'"
            ).fetchone()
            assert groups > 1
            assert biggest < 1_000_000
            output = processor._process_pass2(0, intermediate)
        finally:
            os.remove(intermediate)
        rows = processor.con.execute(
            f"SELECT id, h8 FROM read_parquet('{output}')").fetchall()
        processor.con.close()
        for i in range(3):
            assert {c for f, c in rows if f == i} == whole


class TestSplitAt180:
    """Issue #328: a feature already split at the antimeridian, with parts that
    end exactly on -180 and +180, is what convert writes (#274, #322). With few
    vertices away from +-180 it left a > 180-deg gap round 0 and was taken for
    a crosser, so H3 read its edges the short way and filled one cell. It is
    band-split now. The truth is the feature cut into four 90-deg strips, each
    filled on its own."""

    _STRIPS = [(-180, -90), (-90, 0), (0, 90), (90, 180)]

    @staticmethod
    def _fill(con, wkt, res):
        con.execute(f"CREATE OR REPLACE TABLE t AS SELECT 1 AS id, ST_GeomFromText('{wkt}') AS geom")
        sql = geom_to_h3_cells(con, "t", zoom=res, keep_cols=["id"])
        return {r[0] for r in con.execute(f"SELECT DISTINCT UNNEST(h3id) FROM ({sql})").fetchall()}

    def _truth(self, con, wkt, res):
        cells = set()
        for lo, hi in self._STRIPS:
            parts = con.execute(f"""
                SELECT ST_AsText(UNNEST(ST_Dump(ST_Intersection(
                    ST_GeomFromText('{wkt}'), ST_MakeEnvelope({lo}, -90, {hi}, 90)))).geom)
            """).fetchall()
            for (part,) in parts:
                if part.startswith("POLYGON") and not part.endswith("EMPTY"):
                    cells |= set(con.execute(
                        f"SELECT h3_polygon_wkt_to_cells('{part}', {res})").fetchone()[0])
        return cells

    @pytest.mark.timeout(120)
    @pytest.mark.parametrize("wkt, res", [
        ("POLYGON((-180 -78,-100 -78,100 -78,180 -78,180 -50,100 -50,-100 -50,-180 -50,-180 -78))", 3),
        ("POLYGON((-180 -78,-170 -78,170 -78,180 -78,180 -50,170 -50,-170 -50,-180 -50,-180 -78))", 3),
        ("POLYGON((-180 80,-100 80,100 80,180 80,180 90,-180 90,-180 80))", 3),
        ("POLYGON((-180 -78,180 -78,180 -50,-180 -50,-180 -78))", 3),
        ("MULTIPOLYGON(((170 50,180 50,180 55,170 55,170 50)),"
         "((-180 50,-170 50,-170 55,-180 55,-180 50)))", 4),
    ], ids=["band-at-100", "band-at-170", "cap-at-100", "band-dense", "crosser-split-at-180"])
    def test_split_feature_fills_its_strips(self, wkt, res):
        con = setup_duckdb_connection()
        got, truth = self._fill(con, wkt, res), self._truth(con, wkt, res)
        con.close()
        assert len(truth) > 100
        assert got == truth

    @pytest.mark.timeout(60)
    def test_a_ring_across_180_with_vertices_on_both_sides_is_still_a_crosser(self):
        """Written with explicit vertices on -180 and +180, a ring that really
        runs across 180 doubles back on itself in the plane. It is invalid
        there, so it stays a crosser and fills the short way."""
        ring = ("POLYGON((170 50,180 50,-180 50,-170 50,-170 55,"
                "-180 55,180 55,170 55,170 50))")
        split = ("MULTIPOLYGON(((170 50,180 50,180 55,170 55,170 50)),"
                 "((-180 50,-170 50,-170 55,-180 55,-180 50)))")
        con = setup_duckdb_connection()
        got, truth = self._fill(con, ring, 4), self._truth(con, split, 4)
        con.close()
        assert got == truth


class TestRepartitionSortRanges:
    """A large h0 partition is sorted in id ranges and streamed into its one
    file (#339). The file must be the one a single whole-partition sort writes:
    same rows, same order, same metadata."""

    H0S = (577199624117288959, 577727389698621439)

    def _fixture(self, tmpdir, n_features=60, dup_source=False):
        """Source of n_features with text attributes, and three chunk files of
        (fid, h10, h9, h8, h0) rows in random order, 1-40 rows per feature, each
        feature in one of two h0 cells (a few in both)."""
        con = setup_duckdb_connection()
        src = f"{tmpdir}/source.parquet"
        ids = "range(1, {n} + 1)".format(n=n_features)
        if dup_source:
            ids = f"(SELECT * FROM {ids} UNION ALL SELECT 7)"
        con.execute(f"""
            COPY (SELECT i::BIGINT AS _cng_fid,
                         'name ' || i AS name, 'kind ' || (i % 5) AS kind,
                         ST_Point(i, i) AS geometry
                  FROM {ids} t(i)) TO '{src}' (FORMAT PARQUET)""")
        chunks = f"{tmpdir}/chunks"
        os.makedirs(chunks)
        a, b = self.H0S
        rows = f"""
            SELECT f::BIGINT AS _cng_fid,
                   (622236750694711295 + f * 1000 + k)::UBIGINT AS h10,
                   (617733151067340799 + f * 100 + k // 7)::UBIGINT AS h9,
                   (613229551439970303 + f * 10 + k // 49)::UBIGINT AS h8,
                   (CASE WHEN f % 2 = 0 OR (f % 9 = 0 AND k % 2 = 0)
                         THEN {a} ELSE {b} END)::UBIGINT AS h0
            FROM range(1, {n_features} + 1) t(f),
                 LATERAL range(1 + (f * 7) % 40) s(k)"""
        for part in range(3):
            con.execute(f"""COPY (SELECT * FROM ({rows}) WHERE _cng_fid % 3 = {part}
                            ORDER BY random()) TO '{chunks}/chunk_{part:06d}.parquet'
                            (FORMAT PARQUET)""")
        con.close()
        return src, chunks

    def _run(self, tmpdir, src, chunks, out, **kwargs):
        repartition_by_h0(chunks_dir=chunks, output_dir=f"{tmpdir}/{out}",
                          source_parquet=src, cleanup=False, **kwargs)
        con = duckdb.connect()
        result = {}
        for h0 in self.H0S:
            path = f"{tmpdir}/{out}/h0={h0}/data_0.parquet"
            result[h0] = {
                "rows": con.execute(f"SELECT * FROM read_parquet('{path}')").fetchall(),
                "kv": {k: v for k, v in con.execute(
                    f"SELECT key::VARCHAR, value::VARCHAR FROM parquet_kv_metadata('{path}')"
                ).fetchall() if k != "built_at"},
            }
        con.close()
        return result

    @pytest.fixture(autouse=True)
    def _no_s3(self, monkeypatch):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "")
        monkeypatch.delenv("CNG_SORT_RANGE_ROWS", raising=False)

    @pytest.mark.timeout(60)
    def test_ranges_write_the_same_file_as_one_sort(self, capsys):
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir)
            whole = self._run(tmpdir, src, chunks, "whole")
            assert "id ranges" not in capsys.readouterr().out
            ranged = self._run(tmpdir, src, chunks, "ranged", sort_range_rows=50)
            assert "sorted in" in capsys.readouterr().out
            for h0 in self.H0S:
                assert ranged[h0]["rows"] == whole[h0]["rows"]
                assert len(whole[h0]["rows"]) > 50
                assert ranged[h0]["kv"] == whole[h0]["kv"]
                assert "cng_datasets_version" in ranged[h0]["kv"]
                ids = [r[0] for r in ranged[h0]["rows"]]
                assert ids == sorted(ids)

    @pytest.mark.timeout(60)
    def test_range_smaller_than_one_feature(self):
        """Every feature is its own range; its rows are never split."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir, n_features=12)
            whole = self._run(tmpdir, src, chunks, "whole")
            ranged = self._run(tmpdir, src, chunks, "ranged", sort_range_rows=1)
            for h0 in self.H0S:
                assert ranged[h0]["rows"] == whole[h0]["rows"]

    @pytest.mark.timeout(60)
    def test_env_var_sets_the_range(self, monkeypatch, capsys):
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir)
            monkeypatch.setenv("CNG_SORT_RANGE_ROWS", "40")
            self._run(tmpdir, src, chunks, "ranged")
            assert "at most ~40 rows sorted at once" in capsys.readouterr().out

    @pytest.mark.timeout(60)
    def test_duplicate_source_ids_fail_before_upload(self, monkeypatch):
        """A non-unique id multiplies rows in the join; that is wrong output,
        so it fails instead of publishing the partition."""
        # The completeness check counts source rows, so it would catch this
        # case first; the row check must stand on its own.
        monkeypatch.setenv("CNG_SKIP_COMPLETENESS_CHECK", "1")
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir, dup_source=True)
            with pytest.raises(RuntimeError, match="not unique"):
                repartition_by_h0(chunks_dir=chunks, output_dir=f"{tmpdir}/out",
                                  source_parquet=src, cleanup=False,
                                  sort_range_rows=50)
            # Feature 7 is odd, so it is in the second h0 cell.
            assert not os.path.exists(f"{tmpdir}/out/h0={self.H0S[1]}")

    # --- divided among pods (#442) ---

    def _in_parts(self, tmpdir, src, chunks, out, pod_rows, **kwargs):
        plan, log = f"{tmpdir}/plan/_repartition_plan.parquet", f"{tmpdir}/termination"
        Path(log).touch()
        n = repartition_by_h0(chunks_dir=chunks, output_dir=f"{tmpdir}/{out}",
                              source_parquet=src, cleanup=False, plan_url=plan,
                              pod_rows=pod_rows, termination_log=log, **kwargs)
        return n, plan, Path(log).read_text()

    @pytest.mark.timeout(120)
    @pytest.mark.parametrize("range_rows", [None, 50])
    def test_parts_write_the_same_files_as_one_pod(self, range_rows, capsys):
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir)
            whole = self._run(tmpdir, src, chunks, "whole")
            n, plan, reported = self._in_parts(tmpdir, src, chunks, "parts", 1,
                                               sort_range_rows=range_rows)
            assert n == 2 and reported == "parts=2\n"
            assert not os.path.exists(f"{tmpdir}/parts"), "the plan step wrote hex"

            common = dict(chunks_dir=chunks, output_dir=f"{tmpdir}/parts", plan_url=plan)
            repartition_part(part=1, source_parquet=src, **common)
            with pytest.raises(RuntimeError, match="1 of 2 planned h0 partitions are missing"):
                finish_repartition(cleanup=False, **common)
            # A part that is run again, and a surplus one, change nothing.
            for part in (0, 1, 2):
                repartition_part(part=part, source_parquet=src, **common)
            assert "Part 2 is past the plan's 2 parts" in capsys.readouterr().out
            finish_repartition(cleanup=False, **common)

            con = duckdb.connect()
            for h0 in self.H0S:
                path = f"{tmpdir}/parts/h0={h0}/data_0.parquet"
                assert con.execute(
                    f"SELECT * FROM read_parquet('{path}')").fetchall() == whole[h0]["rows"]
                kv = {k: v for k, v in con.execute(
                    f"SELECT key::VARCHAR, value::VARCHAR FROM parquet_kv_metadata('{path}')"
                ).fetchall() if k != "built_at"}
                assert kv.pop("repartition_plan")
                assert kv == whole[h0]["kv"]

    @pytest.mark.timeout(60)
    def test_restarted_part_skips_what_it_published(self, capsys):
        """A preempted part began again from its first partition (#442)."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir)
            whole = self._run(tmpdir, src, chunks, "whole")
            _, plan, _ = self._in_parts(tmpdir, src, chunks, "parts", 1)
            con = duckdb.connect()
            plan_id, = con.execute(f"SELECT value::VARCHAR FROM parquet_kv_metadata('{plan}')"
                                   f" WHERE key::VARCHAR = 'repartition_plan'").fetchone()
            common = dict(chunks_dir=chunks, output_dir=f"{tmpdir}/parts", source_parquet=src)
            repartition_part(part=0, plan_url=plan, **common)
            first, = Path(f"{tmpdir}/parts").glob("h0=*/data_0.parquet")
            written = first.stat().st_mtime_ns

            # The same plan with both partitions in one part, as if the pod had
            # been preempted after the first.
            one = f"{tmpdir}/one.parquet"
            con.execute(f"COPY (SELECT * REPLACE (0 AS part) FROM read_parquet('{plan}')) TO '{one}'"
                        f" (FORMAT PARQUET, KV_METADATA {{repartition_plan: '{plan_id}'}})")
            capsys.readouterr()
            repartition_part(part=0, plan_url=one, **common)
            out = capsys.readouterr().out
            assert "1 of 2 h0 partitions were published by an earlier attempt" in out
            assert "Writing 1 h0 partitions" in out
            assert first.stat().st_mtime_ns == written

            def rows():
                return {h0: con.execute(f"SELECT * FROM read_parquet('{tmpdir}/parts/h0={h0}/"
                                        f"data_0.parquet')").fetchall() for h0 in self.H0S}
            assert rows() == {h0: whole[h0]["rows"] for h0 in self.H0S}
            repartition_part(part=0, plan_url=one, **common)
            assert "2 of 2" in capsys.readouterr().out

            # As many rows, but from another build, which has another plan or none.
            for stamp in ("", ", KV_METADATA {repartition_plan: 'another'}"):
                con.execute(f"COPY (SELECT * REPLACE ('old' AS name) FROM read_parquet('{first}',"
                            f" hive_partitioning=false)) TO '{tmpdir}/old.parquet' (FORMAT PARQUET{stamp})")
                os.replace(f"{tmpdir}/old.parquet", first)
                repartition_part(part=0, plan_url=one, **common)
                assert "1 of 2" in capsys.readouterr().out
                assert rows() == {h0: whole[h0]["rows"] for h0 in self.H0S}

    @pytest.mark.timeout(60)
    def test_string_ids_survive_the_plan(self):
        """The id bounds go through the plan file, so they must keep their type."""
        with tempfile.TemporaryDirectory() as tmpdir:
            con = setup_duckdb_connection()
            src, chunks = f"{tmpdir}/s.parquet", f"{tmpdir}/chunks"
            os.makedirs(chunks)
            con.execute(f"""COPY (SELECT 'o''id ' || i AS site, i AS v, ST_Point(i, i) AS geometry
                            FROM range(20) t(i)) TO '{src}' (FORMAT PARQUET)""")
            a, b = self.H0S
            con.execute(f"""COPY (SELECT 'o''id ' || i AS site, (622236750694711295 + i)::UBIGINT AS h10,
                                         (CASE WHEN i < 9 THEN {a} ELSE {b} END)::UBIGINT AS h0
                                  FROM range(20) t(i)) TO '{chunks}/chunk_0.parquet' (FORMAT PARQUET)""")
            n, plan, _ = self._in_parts(tmpdir, src, chunks, "parts", 5, sort_range_rows=3)
            common = dict(chunks_dir=chunks, output_dir=f"{tmpdir}/parts", plan_url=plan)
            for part in range(n):
                repartition_part(part=part, source_parquet=src, **common)
            finish_repartition(cleanup=False, **common)
            assert con.execute(f"SELECT count(*), sum(v) FROM read_parquet("
                               f"'{tmpdir}/parts/*/*.parquet')").fetchone() == (20, 190)

    @pytest.mark.timeout(60)
    def test_small_hex_or_no_switch_is_done_in_one_pod(self, monkeypatch):
        """Without CNG_REPARTITION_POD_ROWS, a manifest applied by hand must
        never stop at a plan."""
        monkeypatch.delenv("CNG_REPARTITION_POD_ROWS", raising=False)
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir)
            for out, pod_rows in (("small", 10 ** 6), ("byhand", None)):
                n, plan, reported = self._in_parts(tmpdir, src, chunks, out, pod_rows)
                assert n == 0 and reported == "parts=0\n"
                assert not os.path.exists(plan)
                assert os.path.exists(f"{tmpdir}/{out}/h0={self.H0S[0]}/data_0.parquet")
            monkeypatch.setenv("CNG_REPARTITION_POD_ROWS", "1")
            assert self._in_parts(tmpdir, src, chunks, "env", None)[0] == 2

    @pytest.mark.timeout(60)
    @pytest.mark.timeout(120)
    def test_divided_partitions_come_out_the_same(self, capsys):
        """A partition over the budget is written in pieces and joined (#442)."""
        from hexbuild.vector import join_partition
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir)
            whole = self._run(tmpdir, src, chunks, "whole")
            n, plan, reported = self._in_parts(tmpdir, src, chunks, "parts", 200,
                                               sort_range_rows=50, divide=True)
            con = duckdb.connect()
            planned = con.execute(f"SELECT h0, piece, part, sum(n) FROM read_parquet('{plan}')"
                                  f" GROUP BY ALL ORDER BY h0, piece").fetchall()
            assert n == len({part for _, _, part, _ in planned}) > 4
            assert reported == f"parts={n} joins=2\n"
            assert all(rows <= 200 for _, _, _, rows in planned)
            assert {h0: len([1 for h, _, _, _ in planned if h == h0]) > 1 for h0 in self.H0S} == {
                h0: True for h0 in self.H0S}

            out = dict(chunks_dir=chunks, output_dir=f"{tmpdir}/parts", plan_url=plan)
            for part in range(1, n):
                repartition_part(part=part, source_parquet=src, **out)
            first = next(h0 for h0, _, part, _ in planned if part == 0)
            with pytest.raises(RuntimeError, match="pieces missing or short"):
                join_partition(index=self.H0S.index(first), **out)
            repartition_part(part=0, source_parquet=src, **out)
            assert not os.path.exists(f"{tmpdir}/parts"), "a part published an undivided file"

            # Nothing of a finished part is written twice.
            capsys.readouterr()
            repartition_part(part=0, source_parquet=src, **out)
            assert "published by an earlier attempt" in capsys.readouterr().out

            # The pieces are not read as hex output.
            assert repartition_by_h0(chunks_dir=chunks, output_dir=f"{tmpdir}/again",
                                     source_parquet=src, cleanup=False) == 0

            join_partition(index=0, **out)
            with pytest.raises(RuntimeError, match="1 of 2 planned h0 partitions are missing"):
                finish_repartition(cleanup=False, **out)
            for index in (0, 1, 2):
                join_partition(index=index, **out)
            said = capsys.readouterr().out
            assert "was published by an earlier attempt" in said
            assert "Join 2 is past the plan's 2 divided partitions" in said
            finish_repartition(cleanup=False, **out)
            for name in ("parts", "again"):
                for h0 in self.H0S:
                    path = f"{tmpdir}/{name}/h0={h0}/data_0.parquet"
                    assert con.execute(
                        f"SELECT * FROM read_parquet('{path}')").fetchall() == whole[h0]["rows"]

    @pytest.mark.timeout(60)
    def test_a_large_partition_beside_small_ones(self):
        """Only the large one is divided; without `divide` none is."""
        from hexbuild.vector import join_partition
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir)
            whole = self._run(tmpdir, src, chunks, "whole")
            sizes = {h0: len(whole[h0]["rows"]) for h0 in self.H0S}
            budget = (min(sizes.values()) + max(sizes.values())) // 2
            assert min(sizes.values()) < budget < max(sizes.values())
            _, _, reported = self._in_parts(tmpdir, src, chunks, "x", budget, sort_range_rows=20)
            assert reported == "parts=2\n"
            n, plan, reported = self._in_parts(tmpdir, src, chunks, "parts", budget,
                                               sort_range_rows=20, divide=True)
            assert reported == f"parts={n} joins=1\n"
            out = dict(chunks_dir=chunks, output_dir=f"{tmpdir}/parts", plan_url=plan)
            for part in range(n):
                repartition_part(part=part, source_parquet=src, **out)
            join_partition(index=0, **out)
            finish_repartition(cleanup=False, **out)
            for h0 in self.H0S:
                assert duckdb.sql(f"SELECT * FROM read_parquet('{tmpdir}/parts/h0={h0}/data_0.parquet')"
                                  ).fetchall() == whole[h0]["rows"]

    @pytest.mark.timeout(60)
    def test_a_plan_from_before_pieces_still_runs(self):
        """Manifests pull the latest image, which can change during a build."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir)
            _, plan, _ = self._in_parts(tmpdir, src, chunks, "parts", 1)
            old = f"{tmpdir}/old.parquet"
            duckdb.sql(f"COPY (SELECT * EXCLUDE (piece) FROM read_parquet('{plan}')) TO '{old}' (FORMAT PARQUET)")
            out = dict(chunks_dir=chunks, output_dir=f"{tmpdir}/parts", plan_url=old)
            for part in (0, 1):
                repartition_part(part=part, source_parquet=src, **out)
            finish_repartition(cleanup=False, **out)

    def test_divide_partition(self):
        from hexbuild.vector.repartition import divide_partition
        assert divide_partition([40, 40, 40, 90, 10, 20], 100) == [0, 0, 1, 2, 2, 3]
        assert divide_partition([40, 250, 40], 100) == [0, 1, 2]     # one feature over the budget
        assert divide_partition([60, 40], 100) == [0, 0]

    def test_finish_refuses_a_file_from_another_build(self):
        """An earlier build can have the same number of rows."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir)
            _, plan, _ = self._in_parts(tmpdir, src, chunks, "parts", 1)
            common = dict(chunks_dir=chunks, output_dir=f"{tmpdir}/parts", plan_url=plan)
            for part in (0, 1):
                repartition_part(part=part, source_parquet=src, **common)
            stale = f"{tmpdir}/parts/h0={self.H0S[0]}/data_0.parquet"
            duckdb.sql(f"COPY (SELECT * FROM read_parquet('{stale}', hive_partitioning=false))"
                       f" TO '{tmpdir}/other.parquet' (FORMAT PARQUET)")
            os.replace(f"{tmpdir}/other.parquet", stale)
            with pytest.raises(RuntimeError, match="was not written for this plan"):
                finish_repartition(cleanup=False, **common)

    def test_finish_refuses_a_partition_of_the_wrong_size(self):
        """A file left by an earlier build must not pass for this one's."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir)
            _, plan, _ = self._in_parts(tmpdir, src, chunks, "parts", 1)
            common = dict(chunks_dir=chunks, output_dir=f"{tmpdir}/parts", plan_url=plan)
            for part in (0, 1):
                repartition_part(part=part, source_parquet=src, **common)
            stale = f"{tmpdir}/parts/h0={self.H0S[0]}/data_0.parquet"
            duckdb.sql(f"COPY (SELECT * FROM read_parquet('{stale}', hive_partitioning=false)"
                       f" LIMIT 3) TO '{tmpdir}/short.parquet' (FORMAT PARQUET)")
            os.replace(f"{tmpdir}/short.parquet", stale)
            with pytest.raises(RuntimeError, match="has 3 rows, but the plan has"):
                finish_repartition(cleanup=False, **common)

    @pytest.mark.timeout(60)
    def test_parts_through_the_cli(self, monkeypatch):
        """The three commands the generated manifests run."""
        from hexbuild import cli
        monkeypatch.delenv("CNG_REPARTITION_POD_ROWS", raising=False)
        with tempfile.TemporaryDirectory() as tmpdir:
            src, chunks = self._fixture(tmpdir)
            whole = self._run(tmpdir, src, chunks, "whole")
            base = ["hexbuild", "repartition", "--chunks-dir", chunks, "--output-dir",
                    f"{tmpdir}/out", "--source-parquet", src, "--cleanup",
                    "--memory-limit", "2GiB"]

            def run(*args):
                monkeypatch.setattr("sys.argv", base + list(args))
                assert not cli.main()

            for bad in (["--part", "0"], ["--join", "0"], ["--finish"], ["--pod-rows", "5"]):
                with pytest.raises(SystemExit, match="--plan"):
                    run(*bad)
            plan = ["--plan", f"{tmpdir}/plan.parquet"]
            monkeypatch.setenv("CNG_REPARTITION_POD_ROWS", "1")
            run(*plan)
            assert not os.path.exists(f"{tmpdir}/out")
            run(*plan, "--part", "0")
            run(*plan, "--part", "1")
            run(*plan, "--finish")
            for h0 in self.H0S:
                assert duckdb.sql(f"SELECT * FROM read_parquet('{tmpdir}/out/h0={h0}/data_0.parquet')"
                                  ).fetchall() == whole[h0]["rows"]

    def test_cli_can_keep_the_chunks(self, monkeypatch):
        """--cleanup was always on; --no-cleanup reaches both steps that purge."""
        import hexbuild.vector
        from hexbuild import cli
        seen = []
        for step in ("repartition_by_h0", "finish_repartition"):
            monkeypatch.setattr(hexbuild.vector, step,
                                lambda **kw: seen.append(kw["cleanup"]))
        base = ["hexbuild", "repartition", "--chunks-dir", "c", "--output-dir", "o",
                "--source-parquet", "s"]
        for step in ([], ["--plan", "p", "--finish"]):
            for flag in ([], ["--cleanup"], ["--no-cleanup"]):
                monkeypatch.setattr("sys.argv", base + step + flag)
                cli.main()
        assert seen == [True, True, False] * 2

    def test_pack_partitions(self):
        from hexbuild.vector.repartition import pack_partitions
        rows = {1: 250, 2: 60, 3: 50, 4: 40, 5: 10}
        # 1 is over the budget and alone; the rest share, none past 100.
        assert pack_partitions(rows, 100) == [[1], [2, 4], [3, 5]]
        assert pack_partitions({7: 100}, 100) == [[7]]

    def test_default_range_scales_with_memory(self):
        from hexbuild.vector.repartition import default_sort_range_rows
        assert default_sort_range_rows(None) == 50_000_000
        assert default_sort_range_rows("40GiB") == 50_000_000
        assert default_sort_range_rows("80GiB") == 50_000_000
        assert 3_700_000 < default_sort_range_rows("3GiB") < 3_800_000


class TestRepartitionThreads:
    """DuckDB's threads follow the pod, not the host (#339)."""

    def test_cpu_request_sets_threads(self, monkeypatch):
        from hexbuild.vector.repartition import repartition_threads
        con = duckdb.connect()
        monkeypatch.setenv("CNG_POD_CPU", "4")
        assert repartition_threads(con) == 4
        monkeypatch.setenv("CNG_POD_CPU", "1500m")
        assert repartition_threads(con) == 2

    def test_unknown_cpu_is_capped(self, monkeypatch):
        import hexbuild.h3_chunks as h3c
        from hexbuild.vector.repartition import repartition_threads, UNKNOWN_CPU_THREADS
        monkeypatch.delenv("CNG_POD_CPU", raising=False)
        monkeypatch.setattr(h3c, "_cpu_request", lambda: None)
        con = duckdb.connect()
        con.execute("SET threads=48")
        assert repartition_threads(con) == UNKNOWN_CPU_THREADS
        con.execute("SET threads=2")
        assert repartition_threads(con) == 2

    def test_generated_manifest_states_the_cpu(self):
        import yaml
        from hexbuild.k8s import K8sJobManager
        from hexbuild.k8s.workflows import _generate_repartition_job
        with tempfile.TemporaryDirectory() as tmpdir:
            _generate_repartition_job(K8sJobManager(namespace="geo-workflows"), "ds", "b",
                                      Path(tmpdir), None)
            job = yaml.safe_load(open(Path(tmpdir) / "ds-repartition.yaml"))
            c = job["spec"]["template"]["spec"]["containers"][0]
            env = {e["name"]: e.get("value") for e in c["env"]}
            assert env["CNG_POD_CPU"] == c["resources"]["requests"]["cpu"]
