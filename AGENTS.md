# Whisp contributor and AI agent guide

**Note:**
This file is for human contributors and for AI coding assistants (Claude Code loads it through `CLAUDE.md`; Codex, Cursor and others read `AGENTS.md` directly; GitHub Copilot is pointed here from `.github/copilot-instructions.md`).
It defines project-specific coding standards, architectural guidelines, and best practices to ensure consistency and quality in all code contributions.

## Project Overview
Whisp ("What is in that plot?") is a Python package for forest monitoring and deforestation risk assessment using Google Earth Engine (GEE). It implements the "Convergence of Evidence" approach by analyzing multiple satellite datasets to assess plots for compliance with deforestation-related regulations like EUDR.

**Key capabilities**: Process GeoJSON geometries through GEE to extract zonal statistics from 50+ datasets covering tree cover, commodity plantations, and forest disturbances (before/after 2020), then apply risk decision trees for different commodities (coffee, cocoa, rubber, palm oil, soy, livestock, timber).

### Deployment Ecosystem
**CRITICAL**: This package powers multiple production systems. Breaking changes impact:
- **Whisp API** (https://whisp.openforis.org/): Main service endpoint using this package
- **QGIS plugin**: Desktop GIS integration consuming API
- **Dashboards**: Monitoring interfaces relying on API outputs
- **Whisp Map**: EarthMap-based visualization platform (https://whisp.earthmap.org/)

**Two user groups**:
1. **Direct users**: Run package in notebooks with own GEE credentials (smaller group)
2. **API consumers**: Use Whisp API endpoints (larger group, multiple platforms)

**Backward compatibility is essential** - changes to column names, output structure, or risk assessment logic affect all downstream systems.

## Architecture

### Core Pipeline Flow
1. **Input**: GeoJSON → [`stats.py`](src/openforis_whisp/stats.py) converts to Earth Engine FeatureCollections
2. **Dataset Preparation**: [`datasets.py`](src/openforis_whisp/datasets.py) functions (suffix `_prep`) prepare GEE Image/ImageCollection objects
3. **Dataset Combination**: [`datasets.py::combine_datasets()`](src/openforis_whisp/datasets.py) orchestrates dataset filtering and merging
4. **Statistics Extraction**: [`stats.py::whisp_formatted_stats_geojson_to_df()`](src/openforis_whisp/stats.py) runs zonal stats via `reduceRegions()`
5. **Risk Assessment**: [`risk.py::whisp_risk()`](src/openforis_whisp/risk.py) applies decision tree logic to generate risk columns

### Configuration-Driven Design
- [`lookup_datasets.csv`](src/openforis_whisp/parameters/lookup_datasets.csv) defines ALL datasets, context columns, and metadata used in Whisp:
  - `corresponding_variable` column documents which function provides each dataset (for comprehension only, not used in code)
  - Controls which datasets feed into risk calculations: `use_for_risk_pcrop` (perennial crops) and `use_for_risk_acrop` (annual crops), which are currently held identical because the perennial/annual split is not yet wired (together they act as one combined crop-risk flag); plus `use_for_risk_timber` (timber), with `theme_timber` naming the timber question a dataset answers
  - Defines themes: `treecover`, `commodities`, `disturbance_before`, `disturbance_after`, `context_and_metadata`
  - National datasets use ISO2 codes in `ISO2_code` column; global datasets leave blank
- [`config_runtime.py`](src/openforis_whisp/parameters/config_runtime.py) defines output column names and formatting rules
- Schema validation via [`pd_schemas.py`](src/openforis_whisp/pd_schemas.py) using Pandera

## Critical Patterns

### Dataset Function Naming Convention
Functions in [`datasets.py`](src/openforis_whisp/datasets.py) **MUST** follow strict naming:
- Suffix: `_prep` (e.g., `g_jrc_gfc_2020_prep`)
- Prefix: `g_` for global datasets, `nXX_` for national (XX = ISO2 code, e.g., `nci_ocs2020_prep` for Côte d'Ivoire)
- Return: `ee.Image` with `.rename('DatasetName')` matching CSV `name` column

**Example from CSV → Function mapping:**
```csv
name,corresponding_variable
EUFO_2020,g_jrc_gfc_2020_prep
nCI_Cocoa_bnetd,nci_ocs2020_prep
```

### Earth Engine Best Practices
- **Avoid `.getInfo()`**: Keep operations server-side until final `convert_ee_to_df()` call
- **No loops over features**: Use `map()` and `reduceRegions()` for batch processing
- **Cache expensive images**: See `get_water_flag_image()` and `get_admin_boundaries_fc()` in [`stats.py`](src/openforis_whisp/stats.py) - reuses global datasets across all features instead of recreating per-feature
- **Date filtering**: Use module-level `CURRENT_YEAR` constant (from `datetime.now().year`) to avoid repeated calls

### Unit Handling System
Whisp supports both **hectares** and **percent** units:
- Unit type stored in column defined by `stats_unit_type_column` (default: `"Unit"`)
- [`risk.py::detect_unit_type()`](src/openforis_whisp/risk.py) auto-detects or accepts `explicit_unit_type` override
- All rows in a DataFrame **must** use same unit type (no mixing)
- Risk thresholds (e.g., `ind_1_pcent_threshold`) are percentage thresholds regardless of unit type. Default is 10 for all indicators except `ind_2_pcent_threshold` (commodities in 2020), `ind_3_pcent_threshold` (disturbance before 2020) and, for timber, `ind_12_pcent_threshold` (other land in 2020), `ind_13_pcent_threshold` (other land gain after 2020) and `ind_15_pcent_threshold` (cropland in 2020), which default to 50 because a "yes" there leads to a low risk outcome. The 2020 forest type thresholds (`ind_5`, `ind_6`, `ind_14`, `ind_16`) stay at 10%, like `ind_1_pcent_threshold`: they are asked only on plots that `Ind_01_treecover` calls forest (the same forest question in every decision tree), and lead to low only when no change after 2020 is found; `Ind_16_plantation_forest_2020` also turns agriculture after 2020 from high into more info on plantation forest (it may be a harvest), never into low

### Risk Assessment Logic
This section describes `main`, which can be ahead of the released package (see [Branches and releases](#branches-and-releases)).

[`risk.py::whisp_risk()`](src/openforis_whisp/risk.py) implements commodity-specific decision trees:
- **Perennial crops** (coffee, cocoa, rubber, palm): Uses `risk_pcrop` output
- **Annual crops** (soy): Uses `risk_acrop`
- **Cattle**: `risk_cattle`, coming soon (placeholder on branch `feat/cattle-risk`, not on main)
- **Timber**: Uses `risk_timber`, from its own decision tree (`TIMBER_ROOT_TREE` in risk.py): forest types in 2020, then only changes after 2020 (agriculture, conversion into plantation forest, other land gain, disturbance on primary forest); agriculture after 2020 gives high, except on plantation forest in 2020, where it gives more info (it may be a harvest)

Crop decision tree checks in order (the annual crop decision tree skips 3):
1. Forest in 2020? (Indicator 1, `Ind_01_treecover`)
2. Commodity presence in 2020? (Indicator 2)
3. Disturbance before 2020-12-31? (Indicator 3)
4. Disturbance after 2020-12-31? (Indicator 4)

Output values: `"high"`, `"low"`, `"more_info_needed"`

## Development Workflows

### Code Style Principles
**CRITICAL - Maintain existing code patterns**:
- **Keep it simple**: Avoid unnecessary complexity or "clever" solutions
- **Match existing style**: Don't introduce decorators, classes, or patterns not already used in the codebase
- **Functional over OOP**: Whisp uses simple functions, not class hierarchies - maintain this approach (until a future refactor)
- **Limit AI fingerprints**: Code should be indistinguishable from existing codebase in style and complexity

**Examples of what NOT to do**:
- ❌ Adding decorators when rest of codebase uses plain functions
- ❌ Creating abstract base classes when existing code uses simple functions
- ❌ Refactoring simple `if/else` into complex patterns
- ❌ Adding type classes (dataclasses, Pydantic models) where dict/DataFrame suffices

**What TO do**:
- ✅ Use same function signature patterns as existing code
- ✅ Keep logic in simple, readable functions like [`datasets.py`](src/openforis_whisp/datasets.py)
- ✅ Match commenting style and verbosity level
- ✅ Preserve existing code organization (no unnecessary restructuring)

**Note on future refactoring**: While the current functional style works well and should be maintained for consistency, comprehensive refactoring to cleaner patterns is possible as a future deliberate effort. However, any such refactoring should be:
- Discussed and planned (not done piecemeal by AI)
- Applied consistently across the entire codebase
- Not mixed with feature development

### Making Changes Safely
**Before modifying core functionality**:
1. Check if change affects API contract (column names, output structure, risk values)
2. Consider impact on downstream systems (QGIS plugin, dashboards, Whisp Map)
3. Maintain backward compatibility or version changes appropriately
4. Document breaking changes clearly for API consumers

### Branches and releases
- `main` is the trunk: pull requests target it, and it holds the next release in progress, so it is often ahead of PyPI.
- Releases are tagged (`v<version>`); since 3.0.0a25 each release also gets a `release/v<version>` branch with its notebooks pinned to that version. Don't commit to or open pull requests against release branches.
- Releases are made from `main` (see [RELEASING.md](RELEASING.md)).
- A decision tree change also needs the README decision tree images redrawn; ask the maintainers. The images are in `docs/images/`: add a redrawn one under a new dated name (the PyPI page of an earlier release keeps pointing at the old file) and link it in the README by absolute URL.
- AI agents: open a pull request only when the person you work for asks, and for an existing issue only if a maintainer has agreed in it.
- To say what the Whisp App, the API or an installed package does, check the released version first, not `main`. The App and API report the version they run at https://whisp.openforis.org/api/config (`openforisWhispVersion`), which is normally the latest release on PyPI but not always; the README and code of a version are at its tag (`v<version>`).
- For the decision trees of an installed version, call `openforis_whisp.decision_tree_recipe()` instead of reading the README.

### Testing with GEE
```bash
# conftest.py calls init_ee(): needs PROJECT in .env and a local EE sign-in
# (`earthengine authenticate`); with no credentials it opens a browser flow mid-run.
# Set WHISP_CLEAR_EE_CREDS=1 to delete the credentials file after the run (off by default).
pytest  # Runs basic tests for Whisp stats)

# Key test: tests/helpers/test_assess_risk.py
# - Uses fixtures/geojson_example.geojson (~50 test geometries)
# - Tests full pipeline: GeoJSON → stats → risk assessment
```

### Adding New Datasets
1. **Add function to [`datasets.py`](src/openforis_whisp/datasets.py)**: Follow naming convention (`g_*_prep` or `nXX_*_prep`)
2. **Add row to [`lookup_datasets.csv`](src/openforis_whisp/parameters/lookup_datasets.csv)**:
   - Set `corresponding_variable` to function name
   - Set `theme` (treecover/commodities/disturbance_before/disturbance_after)
   - Set both `use_for_risk_pcrop=1` and `use_for_risk_acrop=1` (keep them equal) if dataset should feed into crop risk calculations; the perennial/annual split is not yet wired, so the two columns are held identical
   - Set `use_for_risk_timber=1` if dataset should feed into timber risk calculations. The timber decision tree also reads the crop decision trees' tree cover, commodities and disturbance after 2020 indicators, so a crop-risk dataset with one of those themes needs `use_for_risk_timber=1` too; for a question only the timber decision tree asks (forest type, other land or cropland in 2020, or a change after 2020) set `theme_timber` to the value its `get_cols_ind_*` function in risk.py selects (tests in `tests/helpers/test_risk_helpers.py` check the crop and timber flags against the datasets each decision tree reads)
   - Set `ISO2_code` if national dataset
3. No code changes needed for dataset to appear in output - CSV drives everything!
4. Update documentation files as needed (see Documentation References below)

### Code Quality Tools
```bash
# Poetry for dependency management
poetry install

# Pre-commit hooks handle formatting (pinned black) and run pytest on every commit

pre-commit install  # Set up hooks
```

**Formatting**: the pre-commit `black` hook (pinned version) is what runs; let it reformat rather than running a different black by hand. Ruff is configured in [`pyproject.toml`](pyproject.toml) (`[tool.ruff]`: max complexity 10, line length 120, type hints, import sorting) but its hook is currently disabled.

### Running Locally vs. Colab
- **Local**: Use virtual environment (`.venv`); for development `pip install -e .` from a clone (see README "Developer setup"), for plain use `pip install --pre openforis-whisp`
- **Colab**: See [`notebooks/Colab_whisp_geojson_to_csv.ipynb`](notebooks/Colab_whisp_geojson_to_csv.ipynb) for authentication flow
- **SEPAL**: Special virtual environment setup (see [SEPAL docs](https://docs.sepal.io/en/latest/cli/python.html#virtual-environment))

## Key Gotchas

### Column Name Dependencies
Many column names are hardcoded in various parts of the codebase and external systems. Changing them can break functionality.
Some critical columns:
Indicator (e.g., `Ind_01_treecover`) and risk columns (e.g., `risk_pcrop`) are both hardcoded in [src/openforis_whisp/risk.py](src/openforis_whisp/risk.py).

Further standard column names are defined in [src/openforis_whisp/parameters/lookup_datasets.csv](src/openforis_whisp/parameters/lookup_datasets.csv) (rows where `theme == context_and_metadata`). Two key columns are specifically named to help ensure compatibility with external systems (such as the EU TRACES platform for EUDR):
- `Area` (geometry area in hectares), defined in [src/openforis_whisp/datasets.py](src/openforis_whisp/datasets.py#L23)
- `ProducerCountry` (ISO2 country code), defined in [src/openforis_whisp/advanced_stats.py](src/openforis_whisp/advanced_stats.py)


**When adding datasets/columns:**

- For schema validation (drives output structure prior to risk assessment) the following files must be updated:
  - [src/openforis_whisp/parameters/lookup_datasets.csv](src/openforis_whisp/parameters/lookup_datasets.csv)
  - [src/openforis_whisp/pd_schemas.py](src/openforis_whisp/pd_schemas.py) (validation logic uses the above lookup)

- For documentation (ensures users and downstream systems are aware of new columns):
  - [layers_description.md](layers_description.md) (dataset and column descriptions)
  - [result fields reference](https://whisp.openforis.org/docs/reference/result-fields) (output column documentation for external systems)
In future, updating these may be automated to reduce manual updates to multiple similar files.

### Processing modes
[stats.py](src/openforis_whisp/stats.py):

- `whisp_formatted_stats_geojson_to_df()` is the main entry point and routes by `mode`:
  - `mode="concurrent"`: Uses [advanced_stats.py](src/openforis_whisp/advanced_stats.py) with high-volume EE endpoint for parallel processing
  - `mode="sequential"`: Uses [advanced_stats.py](src/openforis_whisp/advanced_stats.py) with standard EE endpoint for single-threaded processing
  - `mode="local"`: Uses [local_stats.py](src/openforis_whisp/local_stats.py) for privacy-preserving local processing (downloads GeoTIFFs, uses exactextract)
- `whisp_formatted_stats_ee_to_df()` is the FeatureCollection-based path (per-feature reduceRegion on the standard endpoint), used by the drive and geojson wrappers. The old `mode="legacy"` GeoJSON wrapper around it was removed in 3.0.0a20 (#196).

Note `advanced_stats.py` silences `DeprecationWarning` at import, so any package deprecation must use `FutureWarning`.

### GeoJSON Geometry Handling
- Input: GeoJSON features with Polygon/MultiPolygon geometries
- Internal: Stored as string in `geometry_column` (default `"geo"`) during processing
- Conversion: [`data_conversion.py`](src/openforis_whisp/data_conversion.py) handles GeoJSON ↔ EE ↔  DataFrame transformations
- Tracking geometry changes from conversions: as the conversion process to EE can change the geometries, the optional 'geometry_audit_trail' parameter in `whisp_formatted_stats_geojson_to_df()`, allows the user to retain the original geometry column  (prior to conversion to EE) in the output for comparison.

## Documentation References
- [Full dataset list](layers_description.md): Detailed provenance for all 50+ datasets
- [Example notebooks](notebooks/): End-to-end workflows for different use cases
- [Output columns](https://whisp.openforis.org/docs/reference/result-fields): Describes all statistics and risk assessment columns
- [API documentation](https://whisp.openforis.org/api/docs): For Whisp App integration

## Performance Considerations
- **Batch processing**: Process features concurrently in multiple batches via `reduceRegions()` using the GEE high-volume endpoint. Implemented in [`advanced_stats.py::whisp_ee_stats_fc_to_df_concurrent()`](src/openforis_whisp/advanced_stats.py)
- **Local processing**: Privacy-preserving mode downloads GeoTIFFs and uses exactextract for local zonal statistics. Implemented in [`local_stats.py::whisp_stats_local()`](src/openforis_whisp/local_stats.py). Obscures exact plot locations by using shifted/extended bounding boxes.
- **Asset caching**: Water mask and admin boundaries cached at module level in [`stats.py`](src/openforis_whisp/stats.py)
- **Filtering**: Country-based filtering in [`reformat.py::filter_lookup_by_country_codes()`](src/openforis_whisp/reformat.py) reduces the additional national datasets processed per request. Aim to automate this in future to be driven by the input GeoJSON plot locations.
- **Avoid temporal filters in loops**: Use module constants like `CURRENT_YEAR` instead of `datetime.now()` calls
