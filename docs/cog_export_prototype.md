# COG export prototype (February to March 2026)

Notes capturing the `local_stats_cog` branch, which was never merged and is now deleted. The full code is kept at the tag `archive/local_stats_cog` (one commit series, February to March 2026, built against 3.0.0a11-era datasets).

## What it was

A prototype that pre-exports the combined Whisp image as Cloud Optimized GeoTIFFs (COGs) per country to Google Cloud Storage, so plot statistics can be computed without building the Earth Engine image at request time. Three read paths were built and run:

1. **COG-local**: a VRT mosaic over the COG shards (read via `/vsigs/`), then exactextract locally. Entry point `whisp_stats_cog_local()`; returns the same formatted DataFrame as the other modes.
2. **COG-as-image in Earth Engine**: `ee.Image.loadGeoTIFF()` on each shard, mosaicked, then the normal `reduceRegions()` path. `cog_to_hectares_image()` turns the int16 binary bands back into hectare values.
3. **Hybrid**: static bands from the COG plus the six frequently updated alert bands (RADD, DIST, GLAD-L, GLAD-S2, MODIS fire, DETER) live from Earth Engine (`load_country_cog_hybrid()`), so alerts stay current without re-exporting.

## Key design decisions

- **GAUL raster masking** instead of vector `clipToCollection` (which hit Earth Engine memory limits). Export per GAUL level 1 region to stay under the roughly 17 GB per-file export limit, with sharding via `file_dimensions`.
- **int16 mode**: band 1 holds pixel area in hectares times 10 as Int16, data bands are binary 0/1, context bands Int16. About half the size of float32. Extraction uses exactextract `weighted_sum` with the area band as weights, then `_normalize_int16_stats()` restores the usual hectare columns.
- **`exclude_yearly`**: drops the roughly 148 per-year bands, leaving about 48; risk assessment is unaffected. Also added to the regular local mode for smaller downloads.
- **VRT cache** in `~/.whisp/vrt_cache`, also uploaded to the bucket, so repeat runs skip the listing and VRT build.
- File names encode country or GAUL code, dtype, yearly flag, scale and export date, and `list_country_cog_uris()` discovers shards from those parts.

## Key code on the archive tag

- `src/openforis_whisp/export_cog.py` (about 1,850 lines): `export_whisp_image_to_cog()`, `export_country_by_admin()`, `load_country_cog()`, `load_country_cog_hybrid()`, `cog_to_hectares_image()`, `create_vrt_from_gcs()`, `run_exactextract_on_cog()`, `whisp_stats_cog_local()`.
- `src/openforis_whisp/datasets.py` additions: `DYNAMIC_FUNCTIONS` / `DYNAMIC_BAND_NAMES` (the six alert layers), `YEARLY_FUNCTIONS`, `get_gaul_codes_for_iso2()`, `get_country_mask_from_gaul()`.
- `src/openforis_whisp/local_stats.py` additions: `output_dtype="int16"` and `exclude_yearly` for the existing local mode.
- Notebooks `notebooks/whisp_export_cog.ipynb` (export) and `notebooks/whisp_cog_workflow.ipynb` (VRT plus exactextract).
- About 35 benchmark and check scripts under `tests/fixtures/` (`bench_*`, `compare_*`, `speed_*`): random polygons in Côte d'Ivoire comparing COG-local, COG-in-GEE, hybrid and live images, chunk sizes, int16 against float32, and bytes transferred. Their numeric results were not written down; rerunning them needs the exports below.

## What was exported and sizes

Exports went to `gs://whisp_bucket/whisp_cogs/` (bucket location US, standard class) at 10 m, int16, no yearly bands:

- Côte d'Ivoire: 22.2 GB (61 files), including the national cocoa layer
- Colombia: 72.3 GB (232 files)
- Brazil: 721 GB (1,747 files; one run included the yearly bands)
- plus small Yamoussoukro test files

That is 816 GB still stored as of December 2026, roughly 20 USD a month at list prices. The Côte d'Ivoire baseline works out at about 69 KB per km², and a plan script on the tag estimated about 2.0 TB for 29 countries producing commodities in scope of regulations such as the EUDR.

## Why it was parked, and what to know before reviving

- The exports mirror Whisp's combined image, so every dataset change or release needs a re-export per country, and alerts need the hybrid path or frequent refreshes. The stored COGs are from February 2026 bands and column names, both changed since.
- Main has moved: the lookup, indicator columns and local mode were reworked through 2026, so the branch would need rebasing rather than merging.
- A related December 2026 feasibility exercise (not in the repo) looked at the complementary approach of reading provider-hosted COGs directly instead of mirroring the combined image; that avoids re-exports but needs each dataset rule rewritten outside Earth Engine.

To revive: `git checkout archive/local_stats_cog`, start from the two notebooks, and check whether the files under `gs://whisp_bucket/whisp_cogs/` are still worth keeping or should be re-exported.
