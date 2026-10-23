# nhf-params Piece 1, Milestones 1-2: Skeleton and Proving Workflows

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stand up the `nhf-params` library in a new repository so that the toy fabric runs `elevation`, `lulc_nhm_v11`, `dem_derivatives`, `slope`, and `aspect` end to end in-process, through fill and export, with every piece tested and documented.

**Architecture:** Three roots (library / datastore / products). A `Workflow` is a frozen dataclass with a `run(ctx)` function; a hand-written dict registers them; a planner orders a run by dataset ids. The datastore resolves dataset ids to files through a list of locations (local only in this plan). A `Bundle` holds one product version: per-workflow tables plus manifests, then bundle-level fill and export write `prms/` and `statistics/`.

**Tech Stack:** Python 3.12, pixi (conda-forge), pydantic v2, typer, PyYAML, rasterio, geopandas + pyogrio, gdptools (exactextract engine), richdem, scikit-learn (KNN), pytest, ruff. GitLab CI.

**Spec:** `docs/superpowers/specs/2026-10-23-nhf-params-fresh-start-design.md` (in gfv2-params; copied into the new repo by Task 1). Section numbers below refer to it.

**Where the work happens:** the new repo at `/caldera/hovenweep/projects/usgs/water/impd/nhgf/nhf-params`. Every path in this plan is relative to that root unless it starts with `/`. The code to lift lives in `/caldera/hovenweep/projects/usgs/water/impd/nhgf/gfv2-params` ("gfv2-params" below). Tests run with `pixi run -e dev pytest` on a laptop or a compute node, never on the HPC login node (Task 11's data build is the one exception and is a one-shot script, not pytest).

**Out of this plan (own plans later):** STAC location (milestone 3), tjc validation (4), SLURM backend (5), `version new/status/publish` (6). The `products:` layout and manifests built here are what those plans extend.

## Global Constraints

- No data in the library repo except `tests/toy/` (spec 7.1, 7.9); toy total under 5 MB.
- Workflows never see a path or URL; they call `ctx.datastore` (spec 7.2).
- `Context` exposes exactly: `fabric`, `datastore`, `settings`, `bundle`, `log` (spec 7.4). A workflow needing more is a design conversation.
- Registry is a hand-written dict; no entry points, no directory scanning (spec 7.4).
- Settings default in code next to the workflow; `init` writes them commented out (spec 7.5).
- `schema_version: 1` in every config; pydantic validation errors name the key (spec 7.5).
- Per-workflow table convention (fixed here, used by fill/export/statistics): the id column, then PRMS columns under their PRMS names, then statistic columns named `<prms_name>__<stat>` (double underscore). `stat` is one of `count mean std min p25 p50 p75 max sum coverage`.
- CLI verbs are thin wrappers over `nhf_params.api`; no logic in `cli.py` (spec 7.6).
- Export writes only `prms.columns`; a PRMS name produced by two selected workflows is an error (spec 7.3).
- Fill is KNN with `k=1` over HRU centroids in the fabric CRS, per column, fit set excludes NaN, then derived columns are recomputed (spec 7.3; gfv2-params `scripts/merge_and_fill_params.py:195-300`).
- Lift code from gfv2-params freely but keep it readable; every lifted function gets a one-line docstring saying what it computes, not where it came from.
- Commit after every task with a conventional-commit message; trailer `Co-Authored-By: Claude Fable 5.1 <noreply@anthropic.com>`.

## Review Focus

Inputs the spec implies but no happy-path test covers; each has a pinning test in the owning task.

1. **An HRU with no valid raster cells** (edge HRU, nodata hole): `zonal_stats` must return a row with NaN mean and `coverage == 0`, never drop the HRU (Task 7).
2. **Fabric geopackage whose id column has duplicates or gaps**: `load_fabric` raises naming the column; gaps are allowed, duplicates are not (Task 4).
3. **A raster in a different CRS from the fabric**: `zonal_stats` reprojects the zones to the raster CRS before extraction and the result is unchanged within tolerance (Task 7).
4. **Config with an unknown workflow name or a required dataset nobody produces**: `run` fails before any workflow starts, naming the workflow (or the dataset and its producer) (Task 6).
5. **Two selected workflows producing the same PRMS name**: export raises naming both workflows and the name (Task 10).

---

### Task 1: Repository scaffold

**Files:**
- Create: `pyproject.toml`, `.gitignore`, `.gitlab-ci.yml`, `ruff.toml`, `README.md`, `src/nhf_params/__init__.py`, `src/nhf_params/cli.py`, `tests/test_cli.py`, `docs/superpowers/specs/2026-10-23-nhf-params-fresh-start-design.md` (copy), `docs/superpowers/plans/2026-10-23-nhf-params-piece1-skeleton.md` (copy)

**Interfaces:**
- Produces: console script `nhf-params`; `nhf_params.__version__ = "0.1.0"`; pixi envs `default` and `dev`; `pixi run -e dev test` task.

- [ ] **Step 1: Create the repo**

```bash
mkdir -p /caldera/hovenweep/projects/usgs/water/impd/nhgf/nhf-params && cd $_ && git init -b main
```

- [ ] **Step 2: Write `pyproject.toml`**

`[project]` name `nhf-params`, version `0.1.0`, `requires-python = ">=3.12"`, `[project.scripts] nhf-params = "nhf_params.cli:app"`. `[tool.pixi.workspace]` channels `["conda-forge"]`, platforms `["linux-64", "osx-arm64", "win-64"]`. `[tool.pixi.dependencies]`: python 3.12.*, gdal, rasterio, geopandas, pyogrio, pyproj, shapely, numpy, pandas, pyarrow, pyyaml, pydantic >=2, typer, gdptools, richdem, scikit-learn. `[tool.pixi.pypi-dependencies] nhf-params = { path = ".", editable = true }`. Feature `dev`: pytest, pytest-cov, ruff, pre-commit. Environments: `default = []`, `dev = ["dev"]`. Tasks: `test = "pytest tests -q"`, `lint = "ruff check . && ruff format --check ."`. Copy the conda-forge-vs-pypi comment block idea from gfv2-params `pyproject.toml` in one sentence, not verbatim.

- [ ] **Step 3: Write the failing test**

`tests/test_cli.py`:
```python
from typer.testing import CliRunner
from nhf_params.cli import app

def test_version_flag_prints_version():
    result = CliRunner().invoke(app, ["--version"])
    assert result.exit_code == 0
    assert "0.1.0" in result.output
```

- [ ] **Step 4: `pixi install` and run the test to see it fail**

Run: `pixi install && pixi run -e dev pytest tests/test_cli.py -v`
Expected: FAIL with `ModuleNotFoundError` or missing `app`.

- [ ] **Step 5: Implement `src/nhf_params/__init__.py` (`__version__`) and `src/nhf_params/cli.py`**

`app = typer.Typer(no_args_is_help=True)` with a `--version` callback option that echoes `__version__` and exits. No other commands yet.

- [ ] **Step 6: Run the test, expect PASS**

- [ ] **Step 7: Add `ruff.toml` (line-length 100, select `E F I UP B`), `.gitignore` (`.pixi/`, `__pycache__/`, `*.egg-info`, `site/`), `.gitlab-ci.yml`**

CI: one job `test` on image `ghcr.io/prefix-dev/pixi:latest`, script `pixi install -e dev && pixi run -e dev lint && pixi run -e dev test`, rules: merge requests and `main`.

- [ ] **Step 8: Write `README.md`**

Title, one paragraph of purpose (spec section 1 condensed), install (`pixi install`), and three headers that answer the three questions of spec goal 1, each with one sentence and a link to a docs page that Task 16 creates: `docs/datasets.md`, `docs/adding-a-workflow.md`, `docs/adding-a-fabric.md`.

- [ ] **Step 9: Copy the spec and this plan into `docs/superpowers/`, then commit**

```bash
git add -A && git commit -m "chore: scaffold nhf-params (pixi, typer CLI, GitLab CI)"
```

---

### Task 2: Config schema, load, check

**Files:**
- Create: `src/nhf_params/config/__init__.py`, `src/nhf_params/config/schema.py`, `src/nhf_params/config/load.py`, `tests/test_config.py`

**Interfaces:**
- Produces:
  - `class FabricSection(BaseModel)`: `name: str`, `hrus: Path`, `hrus_layer: str`, `id_column: str`, `segments: Path | None = None`, `segments_layer: str | None = None`
  - `class LocationSpec(BaseModel)`: `kind: Literal["local", "stac"]`, `root: Path | None = None`, `url: str | None = None`, `collection: str | None = None`; validator: `local` requires `root`, `stac` requires `url`.
  - `class Config(BaseModel)`: `schema_version: int`, `fabric: FabricSection`, `datastore: list[LocationSpec]`, `products: Path`, `workflows: list[str]`, `output_format: str = "csv"`, `datasets: dict[str, str] = {}` (dataset id → pinned version), `settings: dict[str, dict] = {}`, `fill_k: int = 1`.
  - `load_config(path: Path) -> Config`; `check_config(path: Path) -> list[str]` (empty list means valid; otherwise one human-readable line per error, `"<dotted.key>: <message>"`).
  - `SCHEMA_VERSION = 1`.

- [ ] **Step 1: Write failing tests**

```python
def test_load_minimal_config(tmp_path): ...        # writes a valid YAML, asserts Config fields round-trip
def test_missing_key_names_the_key(tmp_path): ...  # drop `products`; check_config returns ["products: Field required"]
def test_wrong_schema_version_is_an_error(tmp_path): ...  # schema_version: 2 -> message contains "schema_version"
def test_local_location_requires_root(): ...      # LocationSpec(kind="local") raises ValidationError
def test_relative_paths_resolve_against_config_file(tmp_path): ...  # hrus: "tjc.gpkg" -> tmp_path/"tjc.gpkg"
```

- [ ] **Step 2: Run, expect FAIL (module missing)**

- [ ] **Step 3: Implement schema and load**

`load_config` reads YAML, resolves relative `Path` fields against the config file's directory, validates `schema_version == SCHEMA_VERSION` with a message that says what version the library expects and points at `nhf-params config upgrade` (the command itself is milestone 6). `check_config` catches `ValidationError` and formats `loc` joined by dots plus `msg`.

- [ ] **Step 4: Run, expect PASS. Commit: `feat(config): pydantic schema, load_config, check_config`**

---

### Task 3: Config init with layer and id-column detection

**Files:**
- Create: `src/nhf_params/config/init.py`, `tests/test_config_init.py`
- Modify: `src/nhf_params/cli.py` (add `init`, `config check`)

**Interfaces:**
- Consumes: `Config`, `FabricSection` (Task 2).
- Produces: `write_default_config(name: str, hrus: Path, out: Path, *, segments: Path | None = None, id_column: str | None = None, datastore_root: Path | None = None, products: Path | None = None) -> Path`; `detect_layers(gpkg: Path) -> tuple[str, str | None]` (hru layer, segment layer or None); `detect_id_column(gpkg: Path, layer: str) -> str`; `ID_COLUMN_CANDIDATES = ("model_hru_idx", "hru_id", "nhm_id", "id")`; `render_settings_block(registry) -> str` is stubbed to return `""` until Task 6 supplies a registry.

- [ ] **Step 1: Write failing tests** (fixture: a 3-polygon gpkg with layers `nhru` [columns `model_hru_idx`, `nhm_id`] and `nsegment`, built with geopandas in `tests/conftest.py` as `tiny_gpkg`)

```python
def test_detect_layers_prefers_nhru_and_nsegment(tiny_gpkg): ...
def test_detect_id_column_uses_candidate_order(tiny_gpkg): ...   # -> "model_hru_idx"
def test_detect_id_column_raises_when_no_candidate(tmp_path): ... # gpkg with only "foo" column; message lists candidates and says pass --id-column
def test_written_config_loads_and_has_commented_settings(tiny_gpkg, tmp_path): ...  # load_config(out) works; file text contains "# settings:"
def test_init_cli_writes_file(tiny_gpkg, tmp_path): ...  # CliRunner: ["init", "demo", "--hrus", str(tiny_gpkg), "--out", str(tmp_path/"demo.yml")]
```

- [ ] **Step 2: Run, expect FAIL**

- [ ] **Step 3: Implement**

`detect_layers` uses `pyogrio.list_layers`; hru layer is the first polygon layer named `nhru` else the first polygon layer; segment layer is `nsegment` if present else the first line layer else None. Defaults when not given: `datastore_root = out.parent / "datastore"`, `products = out.parent / "products"`, `workflows = ["elevation"]`. The written YAML has a comment header (two lines: what the file is, how to check it) and ends with the commented-out settings block.

- [ ] **Step 4: Add CLI**: `nhf-params init NAME --hrus PATH [--segments PATH] [--id-column COL] [--out PATH]` (default out `./NAME.yml`), and `nhf-params config check PATH` printing each error line and exiting 1 if any.

- [ ] **Step 5: Run, expect PASS. Commit: `feat(config): init writes a default fabric config with detected layers`**

---

### Task 4: Fabric loading

**Files:**
- Create: `src/nhf_params/fabric.py`, `tests/test_fabric.py`

**Interfaces:**
- Consumes: `FabricSection` (Task 2).
- Produces: `@dataclass class Fabric: name: str; hrus: gpd.GeoDataFrame; id_column: str; segments: gpd.GeoDataFrame | None; crs: CRS`; `load_fabric(section: FabricSection) -> Fabric`; `Fabric.ids -> pd.Index` (sorted ids); `Fabric.centroids -> np.ndarray` shape `(n, 2)` in `crs`.

- [ ] **Step 1: Write failing tests**

```python
def test_load_fabric_reads_hrus_and_segments(tiny_gpkg): ...        # 3 HRUs, segments not None, crs == 5070
def test_load_fabric_without_segments(tiny_gpkg): ...               # segments None when section.segments is None
def test_duplicate_ids_raise_naming_the_column(tmp_path): ...       # message contains "model_hru_idx" and "duplicate"
def test_gaps_in_ids_are_allowed(tmp_path): ...                     # ids 1,2,5 load fine
def test_non_integer_id_column_raises(tmp_path): ...
```

- [ ] **Step 2: Run, expect FAIL. Step 3: Implement with `gpd.read_file(..., layer=...)` (pyogrio engine). Step 4: PASS. Commit: `feat(fabric): load HRUs and segments with id validation`**

---

### Task 5: Local datastore and catalog

**Files:**
- Create: `src/nhf_params/datastore/__init__.py`, `src/nhf_params/datastore/catalog.py`, `src/nhf_params/datastore/local.py`, `tests/test_datastore_local.py`
- Modify: `src/nhf_params/cli.py` (add `datastore list|describe|add`)

**Interfaces:**
- Consumes: `LocationSpec` (Task 2).
- Produces (`catalog.py`):
  - `@dataclass(frozen=True) class Asset: key: str; href: str; media_type: str`
  - `@dataclass(frozen=True) class Dataset: id: str; version: str; kind: Literal["raster", "table", "vector"]; scope: Literal["shared", "fabric"]; fabric: str | None; description: str; assets: tuple[Asset, ...]; provenance: dict`
  - `dataset_to_item(d: Dataset) -> dict` and `item_to_dataset(item: dict) -> Dataset`. Item shape (pinned): STAC `Feature` with `id = f"{d.id}-{d.version}"`, `geometry: None`, `properties` holding `description`, `nhf:dataset_id`, `nhf:version`, `nhf:kind`, `nhf:scope`, `nhf:fabric`, `nhf:provenance`, and `assets` keyed by `Asset.key` with `href`, `type`.
  - `MEDIA_TYPES = {"raster": "image/tiff; application=geotiff", "table": "application/x-parquet", "vector": "application/geopackage+sqlite3"}`.
- Produces (`local.py`): `class LocalLocation(root: Path)` with `catalog_path = root / "catalog.json"`, `list() -> list[Dataset]`, `find(id, *, version=None, fabric=None) -> Dataset | None` (newest version by string sort when `version` is None; fabric-scoped match requires `fabric`), `add(id, src: Path, *, version: str, kind, description, scope="shared", fabric=None, provenance=None, copy=True) -> Dataset` (destination `root/<id>/<version>/<src.name>` or `root/fabrics/<fabric>/<id>/<version>/<src.name>`; asset key `disk-local`), `path_for(d: Dataset) -> Path`.
- Produces (`__init__.py`): `class Datastore(locations: list[LocalLocation])` with `from_config(specs: list[LocationSpec]) -> Datastore` (raises `NotImplementedError("stac locations arrive in milestone 3")` for `kind == "stac"`), `resolve(id, *, version=None, fabric=None) -> tuple[Dataset, LocalLocation]` (fabric namespace first, then shared; raises `DatasetNotFound(id)`), `open_raster(id, **kw) -> rasterio.DatasetReader`, `read_table(id, **kw) -> pd.DataFrame`, `read_vector(id, **kw) -> gpd.GeoDataFrame`, `register(id, src, **kw) -> Dataset` (adds to the first local location), `list() -> list[Dataset]`.

- [ ] **Step 1: Write failing tests** (fixture `tiny_raster(tmp_path)` writes a 10x10 float32 GeoTIFF in EPSG:5070)

```python
def test_add_copies_file_and_writes_catalog(tmp_path, tiny_raster): ...   # root/dem/2026-01/dem.tif exists; catalog.json has 1 feature with nhf:dataset_id == "dem"
def test_find_returns_newest_version_by_default(tmp_path, tiny_raster): ... # add 2026-01 and 2026-02 -> version == "2026-02"
def test_fabric_scope_lands_under_fabrics_dir(tmp_path, tiny_raster): ...   # root/fabrics/toy/land_mask/v1/...
def test_resolve_prefers_fabric_namespace(tmp_path, tiny_raster): ...
def test_open_raster_returns_readable_dataset(tmp_path, tiny_raster): ...   # ds.read(1).shape == (10, 10)
def test_missing_dataset_raises_dataset_not_found(tmp_path): ...
def test_item_round_trips(): ...                                            # item_to_dataset(dataset_to_item(d)) == d
def test_stac_location_is_not_implemented_yet(): ...
```

- [ ] **Step 2: Run, expect FAIL. Step 3: Implement.** `catalog.json` is `{"type": "FeatureCollection", "features": [...]}`, rewritten atomically (write temp, rename). `add` with `copy=False` records the source path as the asset href without copying (for very large HPC files).

- [ ] **Step 4: CLI**: `datastore list CONFIG` (table: id, version, scope, kind, description), `datastore describe CONFIG ID`, `datastore add CONFIG ID PATH --version V --kind K --description D [--scope fabric] [--no-copy]`.

- [ ] **Step 5: PASS. Commit: `feat(datastore): local location with STAC-shaped catalog`**

---

### Task 6: Workflow model, Context, registry, planner, local backend, `api.run`

**Files:**
- Create: `src/nhf_params/workflow.py`, `src/nhf_params/context.py`, `src/nhf_params/products/__init__.py`, `src/nhf_params/products/bundle.py`, `src/nhf_params/planner.py`, `src/nhf_params/backends/__init__.py`, `src/nhf_params/backends/local.py`, `src/nhf_params/workflows/__init__.py`, `src/nhf_params/api.py`, `tests/test_workflow_model.py`, `tests/test_bundle.py`, `tests/test_planner.py`, `tests/test_run_local.py`
- Modify: `src/nhf_params/cli.py` (add `run`, `workflows list|describe`), `src/nhf_params/config/init.py` (`render_settings_block` reads the real registry)

**Interfaces:**
- Consumes: `Config`, `Fabric`/`load_fabric`, `Datastore`.
- Produces (`workflow.py`):
  - `@dataclass(frozen=True) class PrmsColumn: prms: str; processes: tuple[str, ...]; units: str = ""`
  - `@dataclass(frozen=True) class PrmsBlock: columns: dict[str, PrmsColumn]; defects: dict[str, str] = {}; provenance: dict[str, str] = {}` (keys of `columns` are table column names; `prms` is the exported name; identity in every case this plan ports)
  - `@dataclass(frozen=True) class Produced: id: str; kind: Literal["parameter", "raster", "table"]; scope: Literal["shared", "fabric"] = "shared"`
  - `@dataclass(frozen=True) class Resources: memory_gb: int = 8; hours: float = 1.0; cpus: int = 4`
  - `@dataclass(frozen=True) class Workflow: name: str; kind: Literal["aggregation", "raster"]; requires: tuple[str, ...]; produces: tuple[Produced, ...]; run: Callable[["Context"], None]; prms: PrmsBlock | None = None; fill_columns: tuple[str, ...] = (); derived: dict[str, Callable[[pd.DataFrame], pd.Series]] = {}; defaults: dict = {}; resources: Resources = Resources(); readme: Path | None = None`
  - `Workflow.parameter_ids -> tuple[str, ...]` (produced ids with kind `parameter`).
- Produces (`context.py`): `@dataclass class Context: fabric: Fabric; datastore: Datastore; settings: dict; bundle: Bundle; log: logging.Logger; _workflow: Workflow` with `write_parameters(df: pd.DataFrame) -> Path` (checks `fabric.id_column` present and every `parameter_ids` column present, writes table + manifest via bundle) and `write_dataset(produced_id: str, src: Path, *, version: str, description: str) -> Dataset` (checks `produced_id` is in `produces` with kind raster/table, registers with scope/fabric from `Produced`, provenance `{"workflow", "library_version", "config_hash", "inputs"}`).
- Produces (`products/bundle.py`): `class Bundle` with `root: Path`, `fabric: str`, `version: str`; `Bundle.create(products: Path, fabric: str, version: str = "v1") -> Bundle` (dirs `workflows/ prms/ statistics/ logs/`, `manifest.yml` with `fabric, version, created, library_version, status: working`); `Bundle.open(root) -> Bundle`; `Bundle.latest_working(products, fabric) -> Bundle | None`; `write_table(workflow: str, df, manifest: dict) -> Path` (`workflows/<workflow>.csv` + `workflows/<workflow>.manifest.yml`); `read_table(workflow) -> pd.DataFrame`; `read_manifest(workflow) -> dict`; `tables() -> list[str]`.
- Produces (`planner.py`): `order_run(names: list[str], registry: dict[str, Workflow], datastore: Datastore, fabric: str) -> list[Workflow]`; raises `UnknownWorkflow(name)` or `MissingDataset(dataset_id, producer: str | None)` (producer is the registered workflow that would make it, if any). Order: topological by `produces`/`requires`; a required id satisfied by the datastore needs no producer in the run.
- Produces (`backends/local.py`): `run_local(cfg: Config, workflows: list[Workflow], *, registry) -> Bundle` (loads fabric and datastore once, builds a `Context` per workflow with `settings = {**wf.defaults, **cfg.settings.get(wf.name, {})}`, calls `wf.run(ctx)`, logs start/end to `bundle/logs/<workflow>.log`).
- Produces (`workflows/__init__.py`): `WORKFLOWS: dict[str, Workflow] = {}` with a comment showing the one-line-per-workflow form (populated from Task 8 on).
- Produces (`api.py`): `load_config`, `init_config` (re-export), `run(cfg: Config, *, workflows: list[str] | None = None, backend: str = "local") -> Bundle`, `list_workflows() -> list[Workflow]`, `describe_workflow(name) -> str`.

- [ ] **Step 1: Write failing tests**

```python
# test_workflow_model.py
def test_parameter_ids_only_lists_parameters(): ...
def test_workflow_is_frozen(): ...
# test_bundle.py
def test_create_makes_dirs_and_manifest(tmp_path): ...
def test_write_and_read_table_round_trip(tmp_path): ...
def test_latest_working_finds_highest_version(tmp_path): ...   # v1, v2 created -> v2
# test_planner.py (registry of fake workflows a->b, c standalone)
def test_orders_by_dataset_dependency(): ...                   # ["b","a"] -> [a, b]
def test_unknown_workflow_raises(): ...
def test_missing_dataset_names_producer(): ...                 # requires "x" produced by registered-but-unselected "makes_x"
def test_dataset_already_in_datastore_needs_no_producer(tmp_path, tiny_raster): ...
# test_run_local.py (a fake workflow writing a constant column)
def test_run_writes_table_manifest_and_log(tmp_path, tiny_gpkg): ...
def test_settings_merge_defaults_then_config(tmp_path, tiny_gpkg): ...
def test_write_parameters_rejects_missing_parameter_column(...): ...
```

- [ ] **Step 2: FAIL. Step 3: Implement all seven modules.** `config_hash` = sha256 of the workflow's merged settings as sorted JSON, first 12 hex chars. Manifest fields: `workflow, status: built, library_version, config_hash, inputs: [{id, version}], started, finished, rows`.

- [ ] **Step 4: CLI**: `run CONFIG [--workflows a,b]`, `workflows list`, `workflows describe NAME` (prints `describe_workflow`: kind, requires, produces, PRMS columns, README first paragraph). `init` now renders the real commented settings block from `WORKFLOWS[*].defaults`.

- [ ] **Step 5: PASS. Commit: `feat(core): workflow model, bundle, planner, local backend, api.run`**

---

### Task 7: Zonal statistics helper

**Files:**
- Create: `src/nhf_params/zonal.py`, `tests/test_zonal.py`

**Interfaces:**
- Produces: `zonal_stats(raster: Path | rasterio.DatasetReader, zones: gpd.GeoDataFrame, id_column: str, *, categorical: bool = False, prefix: str | None = None) -> pd.DataFrame`. Continuous: one row per zone id (every input id present), columns `count mean std min p25 p50 p75 max sum coverage` (prefixed `<prefix>__` when given). Categorical: one row per id, one column per class value holding the area fraction of that class, prefixed `<prefix>__class_<v>` when given. `coverage = count * cell_area / zone_area` clipped to `[0, 1]`.
- Lift the gdptools call shape from gfv2-params `src/gfv2_params/zonal_runners/zonal.py:50-73` (`UserTiffData` + `ZonalGen(zonal_engine="exactextract", zonal_writer="csv")`), writing gdptools' temp CSV into a `tempfile.TemporaryDirectory` and deleting it. Rename gdptools' `25% 50% 75%` to `p25 p50 p75`.

- [ ] **Step 1: Write failing tests** (fixture: 20x20 raster with known values, 3 square zones aligned to cells, one zone over nodata, one zone outside the raster)

```python
def test_mean_of_aligned_square_is_exact(): ...
def test_every_zone_id_is_present_even_with_no_cells(): ...   # Review Focus 1: NaN mean, coverage == 0
def test_coverage_is_one_for_fully_covered_zone(): ...
def test_zones_in_other_crs_are_reprojected(): ...            # Review Focus 3: zones.to_crs(4326) gives same means within 1e-6
def test_categorical_fractions_sum_to_one(): ...
def test_prefix_is_applied(): ...                             # "hru_elev__mean" in columns
```

- [ ] **Step 2: FAIL. Step 3: Implement. Step 4: PASS. Commit: `feat(zonal): full-statistic zonal helper over gdptools/exactextract`**

---

### Task 8: `elevation` workflow

**Files:**
- Create: `src/nhf_params/workflows/elevation/__init__.py`, `src/nhf_params/workflows/elevation/workflow.py`, `src/nhf_params/workflows/elevation/README.md`, `tests/workflows/test_elevation.py`
- Modify: `src/nhf_params/workflows/__init__.py` (register)

**Interfaces:**
- Consumes: `zonal_stats`, `Context`.
- Produces: `WORKFLOW = Workflow(name="elevation", kind="aggregation", requires=("dem_elevation",), produces=(Produced("hru_elev", "parameter"),), prms=PrmsBlock(columns={"hru_elev": PrmsColumn("hru_elev", (), "m")}), fill_columns=("hru_elev__mean",), derived={"hru_elev": lambda df: df["hru_elev__mean"]})`. `processes` is empty on purpose (gfv2-params `zonal_params.yml:62-67`: no pywatershed Process consumes it). Table: id, `hru_elev`, `hru_elev__*`.

- [ ] **Step 1: Write failing test** (uses `tiny_gpkg` + a 10x10 raster registered as `dem_elevation` in a temp datastore)

```python
def test_elevation_writes_hru_elev_equal_to_mean(tmp_path, ...): ...   # table["hru_elev"] == table["hru_elev__mean"]; one row per HRU
def test_elevation_is_registered(): ...                                  # WORKFLOWS["elevation"] is WORKFLOW
```

- [ ] **Step 2: FAIL. Step 3: Implement `run(ctx)`** in about ten lines: open raster, `zonal_stats(..., prefix="hru_elev")`, set `hru_elev`, `ctx.write_parameters`. README: what, units (metres, from the 30 m NED-derived CONUS DEM), reference (TM 6-B9 §603 note that PRMS uses it in distribution modules), inputs, settings (none).

- [ ] **Step 4: PASS. Commit: `feat(workflows): elevation`**

---

### Task 9: Bundle-level fill

**Files:**
- Create: `src/nhf_params/products/fill.py`, `tests/test_fill.py`

**Interfaces:**
- Consumes: `Bundle`, `Fabric.centroids`, `Workflow.fill_columns`, `Workflow.derived`.
- Produces: `fill_bundle(bundle: Bundle, fabric: Fabric, workflows: list[Workflow], *, k: int = 1) -> dict[str, int]` (workflow name → number of cells filled). For each workflow table: add missing id rows as NaN; for each column in `fill_columns`, KNN (`sklearn.neighbors.NearestNeighbors(n_neighbors=k)`) over centroids of rows with a valid value, fill NaN rows with the mean of the k neighbours; then recompute every `derived` column; add boolean column `filled` (True on any row that had a fill); rewrite the table and set manifest `filled_cells`. The pre-fill table is kept at `workflows/_unfilled/<workflow>.csv`.

- [ ] **Step 1: Write failing tests**

```python
def test_absent_hru_row_is_added_and_filled_from_nearest(): ...
def test_nan_cell_is_filled_but_valid_cells_untouched(): ...
def test_derived_column_is_recomputed_after_fill(): ...        # hru_elev equals filled hru_elev__mean
def test_filled_flag_marks_only_filled_rows(): ...
def test_unfilled_copy_is_preserved(): ...
def test_column_with_no_valid_values_raises(): ...
```

- [ ] **Step 2: FAIL. Step 3: Implement. Step 4: PASS. Commit: `feat(products): KNN gap fill with derived-column recomputation`**

---

### Task 10: Bundle-level export (`prms/`, `statistics/`) and the csv writer

**Files:**
- Create: `src/nhf_params/writers/__init__.py`, `src/nhf_params/writers/csv.py`, `src/nhf_params/products/export.py`, `tests/test_export.py`
- Modify: `src/nhf_params/backends/local.py` (call fill then export after the workflow loop), `src/nhf_params/api.py`

**Interfaces:**
- Produces (`writers`): `WRITERS: dict[str, Writer] = {"csv": write_csv}` where `Writer = Callable[[pd.DataFrame, Path, PrmsColumn | None], Path]`; `write_csv` writes with `float_format="%.10g"`, index off.
- Produces (`export.py`): `export_bundle(bundle: Bundle, workflows: list[Workflow], fabric: Fabric, *, writer: str = "csv") -> list[Path]`. For every `prms.columns` entry: `prms/<prms>.csv` with `[id_column, <prms>]`; `statistics/<prms>.csv` with `[id_column, <prms>, every "<prms>__*" column, filled]`. Raises `DuplicatePrmsName(name, workflow_a, workflow_b)` before writing anything. Raises on NaN in any exported PRMS column (fill ran first, so NaN means a bug).

- [ ] **Step 1: Write failing tests**

```python
def test_export_writes_one_prms_file_per_column(): ...
def test_statistics_file_has_stats_and_filled_flag(): ...
def test_duplicate_prms_name_raises_naming_both_workflows(): ...   # Review Focus 5
def test_nan_in_exported_column_raises(): ...
def test_run_local_ends_with_fill_and_export(tmp_path, ...): ...   # bundle/prms/hru_elev.csv exists after api.run
```

- [ ] **Step 2: FAIL. Step 3: Implement. Step 4: PASS. Commit: `feat(products): export prms/ and statistics/ through the csv writer`**

---

### Task 11: Toy fabric and toy datastore (milestone 1 complete)

**Files:**
- Create: `tests/toy/make_toy.py`, `tests/toy/README.md`, `tests/toy/toy.gpkg`, `tests/toy/datastore/catalog.json`, `tests/toy/datastore/<dataset>/<version>/*.tif` (7 rasters), `tests/toy/toy.yml`, `tests/conftest.py` (add `toy_config`, `toy_datastore` fixtures), `tests/test_toy_end_to_end.py`

**Interfaces:**
- Produces dataset ids (version `tjc-2026-10`): `dem_elevation` (float32, from `/caldera/hovenweep/projects/usgs/water/impd/nhgf/gfv2_param_v2/shared/conus/vrt/elevation.vrt`), `lulc_nhm_v11_cover`, `lulc_nhm_v11_canopy`, `lulc_nhm_v11_loss`, `lulc_nhm_v11_snow_intcp`, `lulc_nhm_v11_srain_intcp`, `lulc_nhm_v11_wrain_intcp` (from `.../input/lulc_veg/nhm_v11/{LULC,CNPY,loss,Snow,SRain,WRain}.tif`), `lulc_nhm_v11_radtrn` (from `.../shared/conus/derived/radtrn_nhm_v11.tif`). The toy HRUs are `model_hru_idx` 1..N of tjc chosen as follows: start from HRU 1, add touching HRUs breadth-first until 20; segments are those intersecting the selection. Rasters are clipped to the selection bounds plus 300 m, written LZW, no predictor.

- [ ] **Step 1: Write `make_toy.py`** using the library itself (`LocalLocation.add` for each clip, `write_default_config` for `toy.yml` with relative paths and `workflows: [elevation]`). It takes `--out tests/toy` and the gfv2-params data root as arguments; it is the only thing in the repo that knows HPC paths, and says so in its docstring.

- [ ] **Step 2: Run it once on a compute node**

Run: `srun -p cpu -A impd --time=00:20:00 --mem=16G pixi run --as-is python tests/toy/make_toy.py --out tests/toy --data-root /caldera/hovenweep/projects/usgs/water/impd/nhgf/gfv2_param_v2`
Expected: 8 datasets listed by `nhf-params datastore list tests/toy/toy.yml`; `du -sh tests/toy` under 5 MB. If over, rerun with `--n-hrus 10`; record the final count in `tests/toy/README.md`.

- [ ] **Step 3: Write the failing end-to-end test**

```python
def test_toy_elevation_end_to_end(toy_config, tmp_path): ...   # api.run(cfg) -> bundle; prms/hru_elev.csv has 20 rows; no NaN; statistics/hru_elev.csv has coverage column
def test_toy_hru_elev_matches_independent_mean(toy_config): ... # for HRU 1: rasterio mask + np.nanmean within 0.5 m of hru_elev
def test_toy_is_under_size_budget(): ...                         # sum of file sizes under tests/toy < 5 MB
```

- [ ] **Step 4: Run, expect PASS (if not, fix the library, not the test). Commit data and tests: `test(toy): 20-HRU tjc clip fabric and local datastore`**

---

### Task 12: `lulc_nhm_v11` workflow

**Files:**
- Create: `src/nhf_params/workflows/lulc_nhm_v11/__init__.py`, `workflow.py`, `cover.py` (lifted helpers), `crosswalk.csv`, `README.md`, `tests/workflows/test_lulc_nhm_v11.py`
- Modify: `src/nhf_params/workflows/__init__.py`

**Interfaces:**
- Consumes: `zonal_stats` (categorical and continuous), `Context`.
- Lift from gfv2-params `src/gfv2_params/lulc.py`: `load_crosswalk`, `class_percentages_from_histogram`, `assign_cov_type`, `rad_trncf_from_density`, `covden_win_from_loss`, and `compute_rad_trncf`'s Beer's-law constant; copy `crosswalks/nhm_v11_nhm.csv` as `crosswalk.csv`. Logic per parameter is gfv2-params `zonal_runners/lulc_prederived.py:128-188`: `cov_type` from the class-fraction decision tree; `covden_sum = mean(canopy)/100`, zero where `cov_type == 0`; `covden_win = covden_sum * (1 - loss/100)` with NaN loss left NaN for fill; `snow_intcp`/`srain_intcp`/`wrain_intcp = mean/100` with NaN → 0; `rad_trncf = rad_trncf_from_density(mean(radtrn))`.
- Produces: `WORKFLOW` with `requires` the 7 dataset ids of Task 11, `produces` the 7 parameters, `prms` columns and processes copied from gfv2-params `zonal_params.yml:322-360`, `fill_columns = ("cov_type", "covden_sum", "covden_win", "snow_intcp", "srain_intcp", "wrain_intcp", "rad_trncf")`, `derived = {}`. Statistics columns: `covden_sum__*` from the canopy raster and `<intcp>__*` from each interception raster; `cov_type__class_<v>` fractions.

- [ ] **Step 1: Write failing tests** (synthetic 2-class cover raster + constant canopy/loss rasters so expected values are exact; plus the toy)

```python
def test_cov_type_follows_crosswalk_decision_tree(): ...
def test_covden_sum_is_zero_where_cov_type_is_zero(): ...
def test_covden_win_nan_when_loss_missing(): ...
def test_interception_nan_becomes_zero(): ...
def test_toy_lulc_runs_and_exports_seven_parameters(toy_config): ...
```

- [ ] **Step 2: FAIL. Step 3: Implement. Step 4: PASS. Commit: `feat(workflows): lulc_nhm_v11 from the pre-derived NHM v1.1 rasters`**

---

### Task 13: `dem_derivatives` raster workflow

**Files:**
- Create: `src/nhf_params/workflows/dem_derivatives/__init__.py`, `workflow.py`, `README.md`, `tests/workflows/test_dem_derivatives.py`
- Modify: `src/nhf_params/workflows/__init__.py`

**Interfaces:**
- Consumes: `Context.write_dataset`, `ctx.datastore.open_raster("dem_elevation")`.
- Produces: `WORKFLOW = Workflow(name="dem_derivatives", kind="raster", requires=("dem_elevation",), produces=(Produced("dem_slope_deg", "raster"), Produced("dem_aspect_deg", "raster")), resources=Resources(memory_gb=64, hours=4))`. Method (gfv2-params `shared_rasters/compute_slope_aspect.py:71-80`): richdem `TerrainAttribute(dem, attrib="slope_degrees")` and `attrib="aspect"`, float64 in, float32 GeoTIFF out, LZW, no predictor, nodata -9999. Version string is `settings["version"]`, defaulting to the input DEM's version. Window-by-window processing is NOT required in this plan (toy scale); the README states the CONUS constraint (spec section 5) as a TODO for piece 3.

- [ ] **Step 1: Write failing tests** (tilted-plane DEM: slope and aspect are analytically known)

```python
def test_slope_of_tilted_plane_is_constant(): ...     # within 0.01 degrees, interior cells
def test_aspect_of_plane_tilted_east_is_90(): ...
def test_outputs_are_registered_as_shared_datasets(): ... # datastore.find("dem_slope_deg") not None; provenance["workflow"] == "dem_derivatives"
```

- [ ] **Step 2: FAIL. Step 3: Implement. Step 4: PASS. Commit: `feat(workflows): dem_derivatives (slope, aspect) as a raster workflow`**

---

### Task 14: `slope` and `aspect` aggregation workflows

**Files:**
- Create: `src/nhf_params/workflows/slope/{__init__.py,workflow.py,README.md}`, `src/nhf_params/workflows/aspect/{__init__.py,workflow.py,README.md}`, `tests/workflows/test_slope.py`, `tests/workflows/test_aspect.py`
- Modify: `src/nhf_params/workflows/__init__.py`

**Interfaces:**
- `slope`: `requires=("dem_slope_deg",)`, `produces=(Produced("hru_slope","parameter"),)`, `fill_columns=("hru_slope__mean",)`, `derived={"hru_slope": slope_fraction}` where `slope_fraction(df) = tan(radians(df["hru_slope__mean"]))` (gfv2-params `raster_ops.py:264`). `prms`: `hru_slope`, processes `("PRMSSolarGeometry", "PRMSAtmosphere")`, units `fraction`.
- `aspect`: `requires=("dem_aspect_deg", "dem_slope_deg")`, `produces=(Produced("hru_aspect","parameter"),)`. Method (gfv2-params `zonal_runners/aspect.py` docstring): zonal mean of `sin(aspect)` and `cos(aspect)` over cells where `slope != 0` (flats excluded, test is exact equality on the slope raster), as `hru_aspect__mean_sin`, `hru_aspect__mean_cos`, plus the raw aspect statistics as `hru_aspect__*` and `hru_aspect__n_aspect_cells`; `fill_columns=("hru_aspect__mean_sin", "hru_aspect__mean_cos")`; `derived={"hru_aspect": circular_mean_deg}` = `degrees(atan2(mean_sin, mean_cos)) mod 360` (gfv2-params `raster_ops.py:269`). `prms`: `hru_aspect`, processes `("PRMSSolarGeometry",)`, units `degrees`. Implementation: build the two masked sin/cos rasters in a temp dir with rasterio (same grid as the aspect raster), run `zonal_stats` on each, keep `mean`.

- [ ] **Step 1: Write failing tests**

```python
def test_hru_slope_is_tan_of_mean_degrees(): ...
def test_aspect_circular_mean_of_350_and_10_is_0(): ...        # two-cell zone -> hru_aspect within 1e-6 of 0.0
def test_flat_cells_do_not_vote(): ...                          # zone with flats + east-facing -> 90
def test_toy_runs_dem_derivatives_then_slope_and_aspect(toy_config): ...  # workflows=["aspect","slope","dem_derivatives"] -> planner orders raster first; prms/hru_slope.csv and prms/hru_aspect.csv exist
```

- [ ] **Step 2: FAIL. Step 3: Implement. Step 4: PASS. Commit: `feat(workflows): slope and aspect aggregation`**

---

### Task 15: Registry contract test and `workflows describe`

**Files:**
- Create: `tests/test_registry_contract.py`
- Modify: `src/nhf_params/api.py` (`describe_workflow` reads README)

- [ ] **Step 1: Write the tests** (they should pass already if Tasks 8-14 followed the pattern; any failure is a real gap)

```python
@pytest.mark.parametrize("name", sorted(WORKFLOWS))
def test_every_workflow_has_readme(name): ...                 # workflows/<name>/README.md exists, first line is "# <name>"
def test_every_aggregation_workflow_has_prms_block(name): ...
def test_every_workflow_has_a_test_file(name): ...            # tests/workflows/test_<name>.py exists
def test_registry_keys_match_workflow_names(): ...
def test_requires_ids_are_produced_by_someone_or_documented(name): ...  # each required id is produced by a registered workflow OR listed in docs/datasets_external.yml (Task 16)
```

- [ ] **Step 2: Run; fix any gap in the owning workflow, not the test. Commit: `test: registry contract for every workflow`**

---

### Task 16: Generated docs and the three-questions pages

**Files:**
- Create: `scripts/build_docs.py`, `docs/datasets_external.yml`, `docs/datasets.md` (generated), `docs/parameters.md` (generated), `docs/workflows.md` (generated), `docs/adding-a-workflow.md`, `docs/adding-a-fabric.md`, `docs/running-on-hpc.md` (stub pointing at milestone 5), `tests/test_docs_fresh.py`
- Modify: `.gitlab-ci.yml` (run the freshness test; it is part of pytest so nothing extra), `README.md` (links already point here)

**Interfaces:**
- `docs/datasets_external.yml`: hand-written list of dataset ids that no workflow produces (`dem_elevation`, the 7 LULC ids) with `description`, `source`, `how_staged` (`datastore add` command).
- `build_docs.py` writes between `<!-- BEGIN GENERATED -->`/`<!-- END GENERATED -->` markers: `datasets.md` (every id from external YAML + every `Produced` raster/table across `WORKFLOWS`, with producer and consumers), `parameters.md` (every `prms.columns` entry: PRMS name, workflow, processes, units), `workflows.md` (each workflow's README inlined under its name).
- `tests/test_docs_fresh.py::test_generated_docs_are_fresh` regenerates into a temp dir and diffs against the committed files.

- [ ] **Step 1: Write the freshness test; run, expect FAIL (files missing). Step 2: Implement `build_docs.py`, run it, write the two hand-written pages:**
  - `adding-a-workflow.md`: the copy-a-neighbour recipe in numbered steps (directory, `WORKFLOW` fields, one registry line, README, test, run the toy, `build_docs.py`).
  - `adding-a-fabric.md`: `init`, edit the handful of lines, `datastore list` to see what is staged, `run`, where the bundle lands. Plain language, one-line commands, absolute paths in examples (collaborator-docs convention).
- [ ] **Step 3: PASS. Commit: `docs: generated datasets/parameters/workflows pages and the two how-to guides`**

---

## Self-review notes

- **Spec coverage:** 7.1 (Task 1, 6), 7.2 local only (5; STAC deferred by name), 7.3 bundle + fill + export + statistics (6, 9, 10; `version *` deferred), 7.4 (6, 8, 12-15; `split`/`merge` and `scope="fabric"` fields exist on the dataclass but no workflow in this plan uses `split`), 7.5 (2, 3; `upgrade` deferred to milestone 6 but the error message already names it), 7.6 (3, 5, 6), 7.7 (10), 7.8 local only (6), 7.9 (11), 7.10 (1 and the files above), 7.11 (16). 7.12 is piece 3.
- **Type consistency:** `Produced`, `PrmsColumn`, `Workflow.derived` taking a DataFrame and returning a Series, `zonal_stats` prefix `<prms>__<stat>`, and `Bundle.write_table(workflow, df, manifest)` are used identically in Tasks 6-14.
- **Review Focus:** 1 and 3 in Task 7, 2 in Task 4, 4 in Task 6, 5 in Task 10.
- **Proportion:** no function bodies except where the method is fixed by the spec or the source being ported.
