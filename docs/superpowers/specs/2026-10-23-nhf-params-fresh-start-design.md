# nhf-params: a fresh-start parameter library — design

**Date:** 2026-10-23
**Status:** approved 2026-10-23 (Rich); next step is the piece-1 implementation plan
**Supersedes nothing.** This describes a NEW repository. gfv2-params keeps running
production until the new library has reproduced its products.
**Companion:** `2026-08-04-snakemake-migration-design.md` (the orchestration rethink
that was investigated and never scheduled; this design makes a different call, see
"Rejected alternatives").

---

## 1. Intent

gfv2-params works and produces correct CONUS parameters, but a geoscientist cannot
read it, adapt it to a new fabric, or change an existing workflow without an AI
assistant holding the map. The new library exists to be **understood and changed by
humans**. Every architectural choice in this document is judged against that first.
Correctness is table stakes; the current repo already has it.

The second driver is operational: code and product live in one folder today, so
every code change is implicitly a product change. The library keeps developing while
modelers depend on published products. The two must be separable.

## 2. Goals

1. A new user can answer three questions from the repository layout alone, without
   reading code:
   - where the input datasets are (DEM derivatives, soils, LULC, geology,
     waterbodies, ...), what each is, and which parameters use it;
   - where a reusable derived dataset goes once built, and how it becomes available
     on both HPC and STAC;
   - where new processing code goes, and what interface it must have to sit next to
     the existing workflows.
2. Config-driven and fabric-independent. A new fabric needs a generated config with
   a handful of edited lines, never new code.
3. Runs on HPC at CONUS scale and on a laptop at VPU scale, from one code path.
4. A complete CLI, and the same operations callable from a notebook, so nhm-assist
   can parameterize a new fabric by importing the library.
5. Products are versioned bundles, immutable once published, with build provenance
   recorded inside.
6. Configs survive library development: a feature added to the library does not
   silently invalidate an existing fabric's config.
7. New parameter workflows and new output formats are added by following a visible
   pattern, not by learning the whole system.
8. The code is simple enough that a geoscientist reads it. Short functions, plain
   names, one obvious way to do each thing.

## 3. Non-goals

- Reproducing gfv2-params feature-for-feature before anyone uses the new library.
  Workflows port one at a time (piece 3 below), each validated against the current
  product.
- Staleness detection. The library never infers what needs re-running from file
  times or git history. Two such tools were built and withdrawn in gfv2-params
  (#215, #218); the recorded lesson stands.
- Rebuilding CONUS rasters on a laptop. Raster generation is HPC work whose outputs
  are published to the datastore for everyone else.
- Publishing the existing CONUS inputs to STAC (piece 2), porting every workflow
  (piece 3), and the PRMS/pywatershed reference corpus (piece 4). Each is its own
  project. This document covers piece 1 only, and designs the datastore interface
  piece 2 must satisfy.

## 4. Anti-goals (what would make this a failure even if it works)

- A repo that passes every test and reproduces gfv2r2 exactly, but where the next
  person still has to ask an AI "where does this value come from?"
- Cleverness. Automatic dependency inference, metaprogrammed registries, plugin
  discovery through entry points, config templating languages. Rich's words:
  "clever often creates more issues." Explicit and a little repetitive beats
  implicit and compact.
- A second orchestration language. Behaviour that lives in batch files or submit
  wrappers rather than in the library (today ~30 `.batch` files and 6 wrappers carry
  logic of their own).
- Needing the cluster to find out whether code works.

## 5. Constraints

- **Environment:** pixi, as in gfv2-params. Pure-Python library, conda-forge geo
  stack (rasterio/GDAL, geopandas, pyogrio, gdptools, richdem/whitebox where a port
  needs them).
- **HPC:** SLURM. Jobs run `pixi run --as-is`; the env is never mutated by a job.
- **STAC:** the NHGF catalog at
  `https://api.water.usgs.gov/gdp/pygeoapi/stac/stac-collection` (pygeoapi,
  47 collections on 2026-10-23). Checked directly: raster collections hold
  GeoTIFF items on OSN S3 (`s3://hytest/nlcd/...`, `image/tiff;
  application=geotiff`); gridded time series are Zarr (`application/vnd+zarr`).
  Items can carry more than one asset for the same data, including a local
  Hovenweep path (`snodas` lists `zarr-s3-osn` AND `zarr-disk-hovenweep`). None of
  the datasets piece 1 needs (DEM derivatives, NHM v1.1 LULC, soils) are in the
  catalog yet. Some rasters used on HPC today come only from STAC, so STAC is a
  first-class transport on HPC, not a laptop-only fallback.
- **Repository host:** code.usgs.gov (GitLab). CI is GitLab CI, not GitHub
  Actions.
- **Laptop storage is scarce.** Rich's colleagues cannot hold clipped CONUS rasters
  locally. Windowed remote reads are the default; a local cache is an option, never a
  requirement.
- **CONUS memory:** full-grid arrays do not fit (16.9 billion cells). Every
  raster-generation step must stream or window. This constraint is inherited
  verbatim from gfv2-params and binds any ported raster workflow.
- **Fabric inputs come from the config, never from CLI arguments or hardcoded paths.**

## 6. Decisions already made (Rich's, as decided)

| Decision | As decided |
| --- | --- |
| New repo, not a refactor | Borrow code freely, start the structure fresh. |
| Readability first | Code and configs as simple as possible; readable by geoscientists. |
| Three separate roots | Library (git, no data), datastore, products. None inside another. |
| Datastore holds every raster | Inputs and derived, CONUS and clipped. CONUS rasters outlive the fabric that built them; small fabrics read windows out of them. |
| Product versioning | One version for the whole fabric bundle: `<fabric>_parameters_<version>`. Per-parameter independent versions rejected as too complicated. |
| Versions are declared, not detected | A human says "new version from vN" and names what to rebuild. Status reports say "differs", never "stale". |
| Two workflow kinds | Raster generation runs on HPC and publishes to the datastore; aggregation runs anywhere, laptop included, reading STAC by default. |
| Preprocessing stays in the library | The download/process/build-a-shared-raster routines are workflows like any other. |
| Develop anywhere, scale on HPC | Full test suite and an end-to-end toy run on a laptop in minutes. |
| `init` generates a complete default config | User edits the few lines that are theirs. |
| Prior repos are inspiration, not source | CLI shape from the climate `data_creation/` work; datastore/product separation from nhf-spatial-targets. No code or debt carried across. |
| Reference corpus is separate | Mostly for AI-assisted search; covers this repo, spatial-targets, climate work, PRMS, pywatershed. Not part of the library. |
| Piece 1 finish line | Toy fabric runs every workflow end to end anywhere; tjc aggregation workflows run from STAC on a laptop and match the current product. SLURM backend proven on tjc-sized work, not CONUS. |
| Proving workflows | `elevation` (plain zonal), `lulc_nhm_v11` (the pre-derived NHM v1.1 rasters, the proven pattern; NALCMS/NLCD come later as a test of adding functionality), DEM derivatives (raster generation). |
| Datastore root | A new directory for this library, not the existing `nhf-datastore` climate tree. |
| Repository host | code.usgs.gov. |

## 7. Design

### 7.1 The three roots

```
nhf-params/            library, a git repo, installable, no data
<datastore>/           named datasets; local directory and/or STAC catalog
<products>/            <fabric>_parameters_<version>/ bundles
```

A user's config names where the datastore and products live. The library never
assumes a layout that puts one inside another, and never writes into the library
checkout.

### 7.2 Datastore

**What it is.** A catalog of named datasets. Each dataset has an id, a human
description, grid metadata (CRS, resolution, extent), a version string, and one or
more **locations** where its bytes can be read. Workflows ask for datasets by id and
receive an opened raster (or vector) handle. They never see a path or a URL.

**Locations and transports.** A datastore config lists locations in priority order:

```yaml
datastore:
  - kind: local
    root: /caldera/.../nhf-datastore          # HPC
  - kind: stac
    url: https://<nhgf-stac>/                 # everywhere
    collection: nhf-params
```

The library tries each location in order and uses the first one that has the
dataset. On HPC that is usually the local directory; for datasets that only live in
STAC it falls through to STAC. On a laptop there is typically only the STAC entry.
Reads are windowed (rasterio over `/vsicurl/` or the STAC asset href); a local
cache directory may be configured and is purely an optimisation.

**Catalog of record.** The STAC catalog is the catalog of record, with one item per
dataset version in an `nhf-params` collection. Following the catalog's own
convention, an item lists every place the same bytes live as separate assets: an
S3/OSN href for everyone, and a `disk-hovenweep` local-path href for HPC. The
library opens the first asset it can reach, local first. Rasters are published as
COGs (`image/tiff; application=geotiff`), read windowed through rasterio; the
reader does not need Zarr for piece 1.

A **local datastore** is a new directory root for this library (not the existing
`nhf-datastore` climate tree, which spatial-targets owns). It holds files under
`<root>/<dataset_id>/<version>/` plus a `catalog.json` of STAC items in the same
shape as the remote ones, so the library has one catalog reader. The local catalog
holds datasets not yet published (freshly built or freshly imported on HPC);
`datastore publish` pushes a dataset's file to OSN and its item to the catalog,
adding the local-path asset so HPC keeps reading from disk.

**Registering a derived dataset.** A raster-generation workflow declares the
dataset ids it produces. On success the library writes the file into the local
datastore under `<root>/<dataset_id>/` and appends its catalog entry with
provenance (library version, config hash, input dataset ids and versions, job id).
That is one of exactly two ways a dataset enters the datastore. The other is
`nhf-params datastore add <id> <path>`, which registers an existing file (an input
staged by hand, or a raster gfv2-params already built) with a catalog entry whose
provenance says `imported` and names the source. Piece 1 uses `add` to bring the
existing CONUS DEM derivatives and the NHM v1.1 LULC rasters into the local
datastore; it does NOT rebuild them. A VRT over a tile directory is registered as
one dataset pointing at the VRT; conversion to a single COG happens at `publish`
time, not at `add` time.

**Dataset versions at run time.** A catalog may hold more than one version of an
id. A run uses the newest unless the fabric config pins one under an optional
`datasets:` block (`dem_elevation_30m: 2026-06`). Whatever was used is written into
the bundle's frozen `config.yml` as explicit pins, so a published bundle is
reproducible even though the user's working config is short. There is no
exists-skip: a raster workflow runs only when it is in the run list. If an
aggregation workflow requires a dataset the datastore does not have, the run fails
before starting and names the workflow that produces it.

**Browsing.** `nhf-params datastore list` prints every dataset with description,
grid, version, locations, and the workflows that consume or produce it. The same
information is rendered into the docs site. This is how goal 1(a) is met.

### 7.3 Products

```
<products>/
  tjc_parameters_v3/
    manifest.yml                 # bundle: fabric, version, created, library version,
                                 #   config snapshot (full copy), parent version
    config.yml                   # the exact config used (frozen copy)
    workflows/
      elevation.csv              # one table per workflow: every column it emits,
      elevation.manifest.yml     #   PRMS and provenance alike
      lulc.csv                   # per-workflow manifest: library version,
      lulc.manifest.yml          #   config-section hash, input dataset ids+versions,
      ...                        #   job id, "built" | "carried from v2"
    prms/
      hru_elev.csv               # one file per PRMS parameter, filled, written by
      cov_type.csv               #   the bundle-level export step from prms.columns
      ...
    statistics/
      hru_elev.csv               # one file per PRMS parameter: the FULL zonal statistics
      ...                        #   behind it (count, mean, std, min, 25/50/75%, max, sum,
                                 #   coverage, fill flag) for modelers and calibration tools
    intermediates/               # optional, per-workflow scratch kept for inspection
    logs/
```

The per-workflow table is the unit of build and versioning; the per-parameter file
is the unit a modeler consumes. Two bundle-level steps sit between them and run
after every workflow in the list:

- **fill**: KNN gap fill of the columns each workflow declares fillable, then
  re-derivation of declared derived columns from their filled sources (the
  gfv2-params rule for `hru_slope`/`hru_aspect`, kept). It reads several
  workflows' tables, which is why it is a bundle step and not a workflow.
- **export**: writes `prms/<name>.csv` from each workflow's `prms.columns` only,
  never provenance or defects, and alongside it `statistics/<name>.csv` carrying
  every zonal statistic gdptools produced for that parameter plus the coverage
  diagnostic and a per-HRU `filled` flag. The shared zonal helper always computes
  the full statistic set, so a workflow never has to ask for it. If two workflows in the run list produce the same
  PRMS name (two LULC sources both emitting `cov_type`), export fails and tells
  the user to pick one in `workflows:`. There is no export flag.

Rules:

- A bundle directory is never modified after `publish`. Until then it is a working
  version and can be rebuilt freely.
- `nhf-params version new --from v2` creates `v3`, copies (or hardlinks) every
  parameter forward, and records `carried from v2` in each manifest. Then the user
  runs the workflows they choose; those overwrite their parameters and manifests
  with `built`.
- Milestone 4 validates `prms/` against gfv2-params' `merged/` (the filled
  product), so fill is in piece 1.
- `nhf-params version status` compares each parameter's manifest to the current
  library version and current config section and prints `same` / `differs
  (library 0.3 -> 0.5)` / `differs (config)`. It never says "stale" and never
  decides anything.
- Output format is per writer (7.7); csv first. The manifest records which writer
  produced each file.

### 7.4 Workflows

A workflow is the unit a contributor adds. One directory per workflow, all with the
same shape:

```
src/nhf_params/workflows/
  elevation/
    __init__.py       # exposes WORKFLOW
    workflow.py       # the one function that does the work
    README.md         # what it computes, the method, the reference, the inputs
  lulc/
  dem_derivatives/
  ...
```

Every `workflow.py` defines one plain object (a dataclass, no inheritance tree):

```python
WORKFLOW = Workflow(
    name="elevation",
    kind="aggregation",                  # or "raster"
    requires=["dem_elevation_30m"],      # dataset ids from the datastore
    produces=["hru_elev"],               # parameter names (aggregation)
                                         #   or dataset ids (raster)
    prms=PrmsBlock(columns={"hru_elev": ["PRMSAtmosphere"]}, ...),
    run=run,                             # the function below
)

def run(ctx: Context) -> None:
    dem = ctx.datastore.open("dem_elevation_30m")
    stats = zonal_mean(dem, ctx.fabric.hrus, id_col=ctx.fabric.id_col)
    ctx.write_parameter("hru_elev", stats)
```

Two optional fields exist for the harder workflows (depression storage needs both,
see 7.12), and the simple ones never mention them:

- `scope="shared" | "fabric"` on each produced dataset. Shared datasets are
  CONUS-wide and fabric-independent; fabric datasets are rasters a fabric needs but
  no other fabric can use (its land mask, its dprst mask). Both live in the
  datastore; fabric-scoped ones under `<root>/fabrics/<fabric>/<id>/<version>/`
  and never in STAC unless published on purpose. `ctx.datastore.open(id)` looks
  in the fabric namespace first, then shared.
- `split` and `merge` functions beside `run`, for a workflow that must fan out
  (D8 routing per VPU, 3DEP depth per tile set). `split(ctx)` returns a list of
  batch descriptions, `run(ctx, batch)` handles one, `merge(ctx, results)` writes
  the dataset. The local backend loops; the SLURM backend turns it into an array
  job plus a merge job. A workflow without `split` is one `run` call.

`Context` gives a workflow exactly five things: the fabric (HRUs, segments, id
column), the datastore, the config section for this workflow, a writer for
parameters or datasets, and a logger. A workflow that needs something else is
asking for a design conversation, not a sixth attribute.

The registry is a plain dict in `workflows/__init__.py`, written by hand:

```python
WORKFLOWS = {w.name: w for w in [elevation.WORKFLOW, lulc.WORKFLOW, ...]}
```

No entry points, no directory scanning. Adding a workflow is: copy a neighbour's
directory, edit it, add one line here, add `tests/workflows/test_<name>.py`, run the
toy fabric. A test asserts every registered workflow has a README, a `prms` block,
and a toy-fabric fixture.

**Dependencies between workflows** are expressed only through dataset ids and
parameter names: `dem_derivatives` produces `dem_slope_30m`; `slope` requires it.
The library orders a run by that graph. There is no `depends_on: <workflow>` key.

**The `prms` block** is kept from gfv2-params because it is the thing that worked:
every emitted column is sorted into `columns` (is the PRMS parameter), `defects`, or
`provenance`, with pywatershed processes per column. The parameter index page is
generated from it and CI fails on drift.

### 7.5 Configuration

Two files, both YAML, both short.

**Fabric config** (`<fabric>.yml`), generated by `nhf-params init <fabric> --hrus
path.gpkg`:

```yaml
schema_version: 1
fabric:
  name: tjc
  hrus: /path/to/tjc.gpkg          # layer and id column detected at init,
  hrus_layer: nhru                 #   written out so the user can see them
  id_column: model_hru_idx
  segments: /path/to/tjc.gpkg
  segments_layer: nsegment
datastore:
  - kind: stac
    url: https://<nhgf-stac>/
products: /path/to/products
workflows: [elevation, slope, aspect, lulc, soils]   # what to build
```

Everything a workflow can be tuned with lives under `settings.<workflow>` and is
**absent by default**: the library carries the defaults in code, next to the
workflow, with a docstring per setting. `init` writes the complete default
`settings:` block commented out so the user sees what exists without owning it.

**Schema versioning.** `schema_version` is in every file from day one. Loading
validates against a pydantic model with a plain error naming the key and its default.
A new feature adds a key with a default and old files keep loading. When a change is
truly incompatible, `nhf-params config upgrade <file>` rewrites the file in place
and prints what it changed. Migrations are small functions in
`config/migrations.py`, one per schema bump.

There is no library-wide base config and no fabric-profile table. One fabric, one
file. The cluster-specific pieces (SLURM account, partition) live in a separate
optional `~/.config/nhf-params/hpc.yml` so a fabric config is portable between HPC
and laptop unchanged.

### 7.6 CLI and notebook API

One CLI entry point, `nhf-params`, with a small fixed verb set. Every verb is a thin
wrapper over one public function in `nhf_params.api`, which is what notebooks and
nhm-assist import. The CLI does argument parsing and printing; nothing else.

```
nhf-params init <fabric> --hrus <gpkg> [--segments <gpkg>]   write a default config
nhf-params config check|upgrade <file>
nhf-params datastore list|describe <id>|add <id> <path>|publish <id>
nhf-params run <config> [--workflows a,b] [--backend local|slurm]
nhf-params version new|status|publish <config> [--from vN]
nhf-params workflows list|describe <name>
```

`api.py` has the matching functions (`init_config`, `run`, `new_version`, ...) and
nothing private. A notebook user does:

```python
import nhf_params as np_
cfg = np_.load_config("tjc.yml")
np_.run(cfg, workflows=["elevation"])
```

### 7.7 Output writers

A writer turns a per-HRU table into a file in the products directory. Writers are
a hand-written dict like workflows, one module each under `writers/`:
`csv.py` first; `netcdf.py`, `geopackage.py` later. A fabric config picks a
writer per bundle (`output_format: csv`). A writer receives the table, the
parameter's `prms` block (for units and attributes), and the destination path.
The CF-compliance expectations for the eventual netcdf writer are recorded in its
README stub now so that it is not an afterthought.

### 7.8 Execution backends

A run is an ordered list of workflow invocations. Two backends execute it:

- `local`: in-process, in order, optionally with a thread/process pool for
  batches. The default. This is what laptops, notebooks, tests, and the toy fabric
  use.
- `slurm`: writes one job script per workflow invocation from a single template,
  chains them with `--dependency=afterok`, and submits. The job script runs
  `nhf-params run <config> --workflows <one> --backend local`. Array jobs are
  used only when a workflow declares `batches` (how to split its HRUs or tiles);
  the array task then runs the same local code on one batch and a final merge
  step joins them.

The invariant: **no behaviour exists only in the SLURM path**. The job script
contains resource flags and one command. Resource requests come from each
workflow's declared `resources` (memory, time, cpus), overridable in `hpc.yml`.
The driver records every job id in the bundle's `logs/` and manifests.

### 7.9 Toy fabric and tests

`tests/toy/` ships a fabric of about 20 HRUs and matching clipped rasters (DEM,
land cover, soils, waterbodies, a few segments), small enough to live in git (target
under 5 MB) and to run every workflow in-process in under a minute. Every workflow
test runs against it. A toy-scale local datastore is built from it by a fixture, so
the datastore code path is tested without network.

A second, opt-in test tier marked `@pytest.mark.network` reads the same toy
datasets from STAC once piece 2 publishes them.

CI runs the full suite on every PR. There is no "only CI can run tests" rule
because nothing in the suite needs a cluster.

### 7.10 Repository layout

```
nhf-params/
  README.md                    # install, 10-line quick start, the three questions
  pyproject.toml               # pixi env, console script
  src/nhf_params/
    api.py                     # the public functions; what notebooks import
    cli.py                     # argument parsing only
    config/                    # schema (pydantic), defaults, init, migrations
    datastore/                 # catalog model, local + stac locations, open()
    products/                  # bundle layout, manifests, version new/status/publish
    fabric.py                  # load HRUs/segments, id column, batching
    context.py                 # the Context handed to every workflow
    workflows/                 # one directory per workflow + the hand-written dict
    writers/                   # csv, later netcdf/geopackage
    backends/                  # local, slurm
    zonal.py                   # the shared zonal-statistics helper (gdptools)
  tests/
    toy/                       # the toy fabric and rasters
    workflows/                 # one test file per workflow
  docs/
    index.md, datasets.md (generated), parameters.md (generated),
    adding-a-workflow.md, adding-a-fabric.md, running-on-hpc.md
```

### 7.11 Documentation as part of the interface

Three generated pages make goal 1 true without reading code:

- `datasets.md`: every dataset in the catalog with its consumers and producer.
- `parameters.md`: every PRMS parameter, its workflow, its process, its reference
  (from the `prms` block).
- `workflows.md`: every workflow with its README inlined.

CI fails when any generated page is stale. The docs are written to be good inputs to
the piece-4 reference corpus: one topic per page, full sentences, no undefined
abbreviations.

### 7.12 How depression storage fits (scoped up front)

Depression storage is the most complicated existing workflow: in gfv2-params it is 16
raster steps with a locked order, 10 count aggregations, 6 ratio steps, a constants
copy, a 150-way tiled sub-pipeline for depth, and a page of gotchas in CLAUDE.md
that exist because the rules live in prose rather than in the structure. It is
scoped here, before any port, to check that the workflow template can hold it. It
can, with the two optional fields above, and the port is a chance to make its
structure say what the gotchas currently say.

**Today everything is per fabric** (`{fabric}/depstor_rasters/`). Sorting the 16
steps by what they actually depend on gives three groups:

| Group | Current steps | Depends on | Becomes |
| --- | --- | --- | --- |
| Fabric-independent rasters | `imperv`, `waterbody`, `endorheic`, `carea_map`, `dprst_depth` (the per-polygon depth compute) | NLCD, NHD waterbodies, FDR, TWI, 3DEP; never the fabric | **Shared raster workflows**, built once for CONUS on HPC, published to the datastore |
| Fabric-dependent rasters | `landmask`, `hru_id`, `vpu_id`, `segment_wbody`, `wbody_connectivity`, `dprst`, `perv`, `routing`, `routing_hru`, `drains_perv`, `drains_imperv` | the fabric's HRUs and segment network | **Fabric raster workflows**, `scope="fabric"`, in the datastore under the fabric namespace |
| Per-HRU parameters | 10 `fractions:` + 6 `ratios:` + `constants:` | the rasters above | **Aggregation workflows**, one per parameter family |

Proposed workflow set, 14 directories replacing the 16 + 10 + 6 + 1:

Shared raster workflows (run on HPC, once per source vintage):

- `nlcd_imperv`: impervious binary at the 50% threshold. Produces `imperv_binary`.
- `waterbodies`: NHD waterbody binary and 8-connected regions. Produces
  `wbody_binary`, `wbody_regions`.
- `endorheic`: the terminus-inside-itself classifier over the FDR's code-0 cells
  plus the majority-area HUC12 test. Produces the `endorheic_comids` table.
- `carea_thresholds`: TWI percentile thresholds per VPU. Produces `carea_t8_binary`,
  `carea_t156_binary`.
- `waterbody_depth`: 3DEP-derived mean depth **per waterbody COMID for every CONUS
  waterbody**, with `split`/`merge` over tile sets. Produces a `waterbody_depth`
  table keyed by COMID. This is the one deliberate change in method: today depth is
  computed for the fabric's own dprst polygon set, so it is per fabric and the tiled
  sub-pipeline is re-run for every fabric. Computing it once for all waterbodies is a
  superset, and a fabric's `dprst_depth_avg` then selects by COMID, preserving
  "same polygon set as the dprst mask" by construction. The Hollister regional
  calibration's donor pool becomes CONUS-wide instead of fabric-restricted; for gfv2
  that is already the case, for small fabrics it is a change the port must measure.

Fabric raster workflows (`scope="fabric"`, run per fabric, laptop-feasible at VPU
scale except routing):

- `fabric_rasters`: rasterise the fabric. Produces `land_mask`, `hru_id`, `vpu_id`.
- `onstream`: the on-stream classifier. Segment-network intersection with positive
  length, minus endorheic, minus the Playa/Ice Mass guardrail, with the
  `min_onstream_comids` / `min_endorheic_comids` floors enforced here, at the
  consuming end. Produces `segment_wbody_comids`, `connected_wbody`,
  `endorheic_wbody`, `onstream_binary`.
- `dprst`: region-level exclusion, the endorheic exemption, the per-cell impervious
  carve, the land mask. Produces `dprst_binary`, `perv_binary`. Its README is where
  the Great Salt Lake case lives.
- `dprst_routing`: D8 trace to the nearest depression with on-stream barriers, the
  reached-HRU label, and the same-HRU restriction, `split` by VPU. Produces
  `drains_to_dprst`, `drains_to_dprst_hru`, `drains_perv_binary`,
  `drains_imperv_binary`.

Aggregation workflows (products):

- `hru_percent_imperv`, `dprst_frac`, `sro_to_dprst` (both ratios),
  `carea` (`carea_max` and `smidx_coef`), `dprst_depth_avg` (plus the
  `op_flow_thres` constant). Each computes its own counts and ratio internally;
  the 10 `fractions:` intermediates stop being config entries and become columns in
  the workflow's table, which is exactly what the `statistics/` file exposes.

**What this buys.** The ordering that is locked in `STEP_ORDER` today falls out of
the dataset graph (`dprst` requires `onstream_binary`, which requires
`endorheic_comids`). The "raw pre-endorheic superset" rule for the BurnAdd guard
becomes `waterbodies` requiring only `segment_wbody_comids`, visible in its
`requires` list. The "`endorheic_wbody` is required, not optional" rule is a
required dataset id rather than a runtime check. A small fabric on a laptop runs
`fabric_rasters`, `onstream`, `dprst`, and the five aggregations against shared
rasters read from STAC; only `dprst_routing` and the shared workflows need HPC.

**What stays hard.** The CONUS memory ceiling for the clump steps (`waterbodies`
and `dprst` regions at ~384 GB) is unchanged by the restructuring; it is a
constraint on the port, not on the template. The classifier rules themselves
(majority-area not intersects, transitive clump walk, strict subtraction) are
preserved verbatim, each in the README of the workflow that owns it.

**Order in piece 3.** Depression storage is ported last, after every zonal workflow,
because it exercises every template feature at once. Its first validation target is
tjc, then oregon, then gfv2r2.

**The port is also a simplification pass.** The current depstor code was built
iteratively over many cycles (#145 through #187 and beyond) and Rich expects
redundancies. When the port happens, each step is read for what it still needs to
do, not transcribed; anything that exists only because of an earlier design that was
later replaced is dropped, with the A/B against the current product as the safety
net. This is deliberately deferred until then, not started now.

## 8. Milestones for piece 1

1. **Skeleton:** config schema + `init`, datastore with local location only,
   products layout, `local` backend, csv writer, toy fabric, CI. `elevation` runs
   on the toy fabric end to end.
2. **Proving workflows:** `lulc` (crosswalk) and `dem_derivatives` (raster kind,
   registers datasets in the local datastore). `slope`/`aspect` follow for free
   since they only consume what `dem_derivatives` produces.
3. **STAC location:** the datastore reads from the NHGF catalog, proven first
   against an item that already exists there (an annual NLCD land-cover GeoTIFF).
   Then the datasets tjc needs (the CONUS DEM derivatives as COGs and the NHM v1.1
   LULC rasters, about ten files) are published to a new `nhf-params` collection
   with `datastore publish`. That is a deliberate, minimal slice of piece 2 pulled
   into piece 1, because the finish line is a laptop run from STAC. If write access
   to the catalog is not in hand when milestone 3 arrives, the laptop run is done
   against a local mirror and the publish becomes piece 2's first task; the
   document is updated to say so.
4. **Validation:** tjc `hru_elev`, `hru_slope`, `hru_aspect`, and the lulc
   parameters match the current gfv2-params tjc product within a stated tolerance,
   recorded in `docs/validation/tjc.md`.
5. **SLURM backend:** the same tjc run submitted through `--backend slurm` produces
   an identical bundle.
6. **Versioning:** `version new --from v1`, rebuild one workflow, `status` shows the
   difference, `publish` freezes it.

## 9. Calls I made (Rich can override any of these)

- **Repo and package name:** `nhf-params` / `nhf_params`, following `nhf-datastore`
  and `nhf-spatial-targets`.
- **No external orchestrator.** A hand-written run list ordered by dataset
  dependencies, executed by a local or SLURM backend. See rejected alternatives.
- **Catalog format is STAC items, also for the local mirror.** One metadata format,
  one reader.
- **Workflow registration is a hand-written dict**, not entry points or scanning.
- **pydantic for config validation**, for the error messages.
- **Settings default in code, not in the config file.** `init` writes them commented
  out.
- **Cluster settings in a separate user-level `hpc.yml`**, so fabric configs are
  portable.
- **Toy fabric ships in git** rather than being fetched.
- **Per-parameter manifests are YAML sidecars** named `<param>.manifest.yml`.
- **SLURM backend uses one job per workflow invocation**, arrays only for declared
  batches.
- **The `prms` block and the generated parameter index carry over** from
  gfv2-params as the one pattern that demonstrably met the readability goal.
- **Existing rasters are imported, not rebuilt.** `datastore add` registers them;
  piece 1 validates against the same CONUS derivatives gfv2-params used.
- **Products are per-workflow tables plus a per-parameter export.** Fill and
  export are bundle-level steps, not workflows; a name collision at export is an
  error, not a flag.
- **Dataset versions resolve to newest unless pinned; the bundle freezes the
  resolved pins.** No exists-skip of raster workflows.
- **STAC reader is rasterio over COGs**, since the catalog's raster items are
  GeoTIFFs; Zarr support is deferred until a workflow needs a gridded time series.
- **Piece 1 publishes the roughly ten datasets tjc needs** to a new `nhf-params`
  collection, with a stated fallback if catalog write access is not available.
- **Local datastore layout is `<root>/<dataset_id>/<version>/`** with a
  `catalog.json` of STAC items; published items carry a local-path asset the way
  the catalog's `snodas` item already does.
- **Fabric-scoped rasters live in the datastore under a fabric namespace**, not
  in the product bundle. They are reusable across that fabric's product versions
  and are rasters, which the bundle never holds.
- **Depression storage splits into shared, fabric, and aggregation workflows**
  (7.12), and waterbody depth becomes a CONUS-wide per-COMID dataset computed
  once. The donor-pool change for small fabrics is measured during the port.
- **`statistics/<param>.csv` ships the full gdptools statistic set** per
  parameter; the zonal helper always computes all of them.

## 10. Left to the builder

- Exact pydantic models and the `Context`/`Workflow` dataclass fields.
- STAC extension fields used for grid metadata and provenance; how `publish` writes
  an item (coordinate with piece 2).
- Tolerances for the tjc validation, chosen from the measured differences and
  recorded with the numbers.
- Batching strategy for aggregation at CONUS scale (gfv2-params batched 10,000 HRUs
  per gpkg; a port should start there).
- Choice of which gfv2-params helper code is lifted verbatim (zonal helpers, the
  LULC crosswalk, DEM derivative kernels) versus rewritten for readability. Lift
  freely; the test is whether a geoscientist can read the result.
- Logging format and where a laptop run writes logs.

## 11. Rejected alternatives

- **Refactor gfv2-params in place.** Rejected by Rich: the structure is the problem.
- **Per-parameter versions.** Too complicated; one bundle version.
- **Staleness detection.** Twice built, twice withdrawn; replaced by declared
  versions and a factual `status`.
- **Snakemake (or Prefect/Dagster).** Investigated for gfv2-params (#141, PoC #142)
  and never scheduled. For this library it would mean a second language the
  geoscientist reader has to learn, and the DAG here is small and static enough that
  a run list ordered by dataset ids is readable in plain Python. Revisit only if
  the number of workflows or their fan-out makes the hand-rolled SLURM chaining
  hard to follow.
- **Plugin discovery via entry points.** Hidden control flow; a hand-written dict
  is one line per workflow and shows up in a diff.
- **Laptop raster generation.** Out of scope; raster products are published once
  from HPC.
- **A profile table of many fabrics in one base config.** One fabric, one file,
  generated.

## 12. Questions from the builder check, resolved

| Question | Resolution |
| --- | --- |
| What is in the NHGF STAC, and in what form? | Catalog inspected 2026-10-23: rasters are GeoTIFF on OSN S3, time series are Zarr, none of piece 1's datasets are present. Reader is rasterio/COG; piece 1 publishes what tjc needs (Rich gave the catalog; the publish-slice decision is my call). |
| Is `nhf-datastore` the root? | No. New root for this library (Rich). |
| Which `lulc` proves the pattern? | `lulc_nhm_v11`, the proven pre-derived rasters; NALCMS or NLCD later as a test of adding functionality (Rich). |
| Where does the repo live? | code.usgs.gov, GitLab CI (Rich). |
| How do existing rasters enter the datastore? | `datastore add` imports them; no rebuild (my call). |
| Is gap fill in piece 1? | Yes, as a bundle-level step; validation is against the filled product (my call). |
| Dataset version at run time; exists-skip? | Newest unless pinned, pins frozen in the bundle; no exists-skip (my call). |
| One file per PRMS parameter vs per-workflow tables? | Both: per-workflow tables are built and versioned, a bundle-level export writes per-parameter files; collisions are errors (my call). |
