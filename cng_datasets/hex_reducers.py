"""The hex reducers raster-workflow accepts.

Kept out of ``raster/cog.py``, which imports GDAL at module level, so the CLI
can offer them as argparse choices without GDAL installed (#373).
"""

# Reducers supported by the exact-extract H3 hex aggregator. "sum"/"mean" are
# coverage-weighted (#84); "mode" is the categorical majority; "max"/"min" are
# coverage-agnostic extrema for peak/"max-over-area" rasters like species
# richness, where sum double-counts and mean averages away the hotspot (#95).
# "fractions" is the area-accounting reducer for categorical sources (#142):
# instead of one dominant class per cell (lossy — minority classes inside a
# mixed cell are absorbed by the mode), it emits one LONG row per present
# class, (value, frac, h<res>), where frac is the class's coverage-weighted
# share of the cell. Area of class X is then the cheap hex join
# SUM(frac * cell_area). nodata is kept as an explicit class so frac sums to
# <= 1 per cell and the nodata/unclassified share is recoverable rather than
# silently inflating the real classes.
# "total" is the area integral of a per-area density (#105): each pixel's
# value times its true spherical area, summed over the cell, so a raster in
# Mg/ha gives Mg per cell and SUM() over the table is the grand total. `sum`
# adds the values themselves, which for a density undercounts by the pixel
# area (6-7x for the 300 m carbon rasters). It needs --value-units with a
# per-area denominator, which sets the scale factor.
# Used both for runtime validation in RasterProcessor.__init__ and as
# argparse `choices=` in the CLI.
VALID_HEX_REDUCERS = ("sum", "mean", "mode", "max", "min", "fractions", "total")
