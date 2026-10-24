# Aggregation, config and product rules

Moved verbatim out of `CLAUDE.md` on 2026-10-24 so it loads only when needed; `CLAUDE.md` points here. Edit the rules here, nowhere else.

## Aggregation (gdptools)

- **gdptools' `masked_mean` returns `0.0`, NOT NaN, for a polygon whose source
  cells are all fill** — so "outside the source's domain" is indistinguishable
  from "genuinely zero" in the aggregated output. For SNODAS this means an HRU
  off the edge of the domain reports `swe = 0` every day and lands in
  `default_no_snow` next to Florida: **1,087 CONUS HRUs (0.30%)**, plus **35,315
  (9.8%)** aggregating over only part of their area. The fix is the `coverage`
  diagnostic (`gfv2_params.aggregate.coverage`, `derive_aggregate.py --mode
  coverage`), joined into Stage 2's CSV alongside `n_years_total` /
  `n_years_dropped`. It is a **diagnostic, never a gate** — a `coverage >= 0.999`
  selection criterion was measured and rejected because it flips ~13.3k CONUS
  HRUs off their empirical curve onto the default. A missing coverage table
  leaves the column NaN ("not measured"), deliberately distinct from a measured
  `0.0`. Note the source footprint is **not static**: SNODAS's valid domain
  expands across the record (31 of the 32 CONUS HRUs reading zero-coverage in
  2004 carry real snow by 2015), so coverage is averaged over one sampled day
  per year — a single-year probe would call a late-covered HRU permanently
  absent. Relatedly, an all-fill *year* is silently consumed as a snow-free year
  and dropped by `annual_sdc`, which is why `n_years_dropped` exists.
- **A consolidated gdptools weight file mixes per-batch index spaces — its
  `(i, j)` are NOT global.** Batched aggregation clips the source grid to each
  batch's own bounds (`driver.subset_to_gdf_bounds`), so every batch's weight
  `(i, j)` index that batch's subset. `derive_aggregate.py --mode merge`
  row-concats the per-batch tables into `{source}_weights_{fabric}.csv`, which is
  therefore safe ONLY for index-agnostic use — `cells_from_weights` does a
  `groupby().size()`, a count, which is why it has always been fine. Anything
  positional (the coverage diagnostic, any future per-cell join) must read the
  per-batch CSVs and pair each with its own `batch_{NNNN}.gpkg`. Mismatched
  indices do not error on their own — they silently address the wrong cells and
  return plausible numbers — so `coverage_from_weights` bounds-checks and raises.
- **`k_perm` is INTENSIVE — aggregate it as an area-weighted mean, never an
  area-prorated sum.** `ssflux.py` originally used gdptools' *extensive* form
  (`Σ Vᵢ·aᵢ/Aᵢ`, dividing by the SOURCE polygon area, the column gdptools labels
  "for extensive variables"), which is correct for population or volume but not
  for a property of the medium. Per-HRU weight sums spanned 3.6e13× instead of
  1.0, inflating spread from a physical 5.6 to an artifactual 15.4 orders of
  magnitude and pinning ~90% of HRUs at the range minimum (#175). Use
  `normalized_area_weight` (gdptools' `wght`) and renormalise by its per-HRU sum
  — that also corrects the 1,828 coverage-gap and 98 overlapping-source HRUs.
  Related traps: `k_perm == 0` is a **no-data flag**, not a measurement, and must
  be excluded rather than floored to `k_perm_min` (-16.48 is simultaneously the
  genuine least-permeable lithology class, 26,441 polygons); `k_perm` has only
  **8 distinct values**, so ~5% of HRUs sitting at the range minimum is real
  geology, not a defect. Normalisation is a **reduce step** — never per batch;
  and never fix the per-batch scope before fixing the log-space aggregation, or
  degeneracy goes from ~90% to 97-100%.

## Config and product rules

- **Every declared config entry needs a `prms:` block, and it is not optional.**
  `builder:`, plus every emitted column sorted into exactly one of three buckets:
  `columns:` (this IS the PRMS parameter), `defects:` (this is *supposed* to be it
  and currently is not — carries `reason`/`recovery`/`issue`), `provenance:` (not a
  PRMS parameter at all). `processes:` is **per column, not per entry** — `ssflux`
  alone spans PRMSSoilzone, PRMSGroundwater and PRMSRunoff across different columns,
  so an entry-level key would report 5 non-runoff parameters as feeding runoff. Use
  `processes: []` for a parameter no pywatershed Process consumes (`hru_elev`), never
  a made-up process name — that would put a phantom heading in the generated index.
  `params_for_process` reads `columns:` ONLY, so a defective column can never be
  returned under a correct-looking parameter name. Guard 1
  (`tests/test_params_index.py`) fails without the block; Guard 2
  (`tests/test_params_index_ondisk.py`) checks the declaration against the on-disk
  header in **both** directions but is data-root-gated, so it SKIPS in CI — record
  its result by SLURM job id, never infer it from a green badge. After editing any
  `prms:` block run `python scripts/build_parameter_index.py`; CI fails if the
  generated tables in `docs/parameter_index.md` are stale.
- **Bringing a fabric up to date is a COMPLETE re-run, not a staleness audit.**
  `./slurm_batch/submit_fabric_rerun.sh [--dry-run] [--from STAGE] [--force] <batches>
  <fabric>` walks `configs/workflow/fabric_rerun.yml` and chains every stage on the
  previous stage's terminal SLURM job. Two tools that instead tried to *detect* which
  products were stale were built and withdrawn (#215, #218): both inferred a semantic
  fact from mtimes and git dates across per-batch stages, in-place fill rewrites, VRT
  indirection and cross-param reads, and **every special case degraded to silence
  rather than to "unknown"**. Do not rebuild that. The manifest is the single source of
  truth for both the driver and the runbook — `python scripts/build_workflow_doc.py`
  regenerates the marked section of `slurm_batch/RUNME.md` from it, so the individual
  stage commands a scientist copies ARE the strings the driver runs, and CI fails if
  they drift. Adding a workflow costs one manifest entry, because granularity is one
  entry per submit wrapper and each wrapper already chains its own internals. Three
  things are load-bearing and easy to get wrong: the driver **skips `scope: shared`**
  (`build_shared_rasters` writes `shared/`, which every fabric reads — rebuilding it
  obliges a re-run of *every* fabric, which is exactly how the 2026-06-30/07-01 rebuild
  silently staled every fabric's elevation and aspect products); **`--force` reaches only stages
  whose `accepts_force` is true** — today the two depstor halves, `depstor_rasters` and
  `depstor_rasters_post`, the only fabric-scope stages whose builders skip existing
  outputs (`shared_rasters` accepts it too, but the driver never runs it). **The depstor
  stack is deliberately SPLIT around `dprst_depth`** (#221): `--stop-before dprst_depth`,
  then the 150-way tiled `submit_dprst_depth.sh`, then `--from dprst_depth`. Do not merge
  it back into one stage. `dprst_depth` falls back to a serial in-process computation
  whenever no tiled parquets are on disk — which is every first build — and run whole,
  the stack reached it before the tiled stage had run: gfv2r2's first run did 9.4% of
  392,672 polygons in 11 h against an 18 h limit. Both halves name the SAME boundary
  step so they partition the stack with no gap; `depstor_params` must follow the tiled
  stage because its `copy_constants` job copies the `op_flow_thres` CSV that stage
  writes. The driver appends `--force` **after** the positionals, so a
  wrapper would absorb it as `max_concurrent`/`n_tile_batches` — or, for snarea, forward
  it to every `sbatch` — rather than rejecting it: the wrappers' unknown-flag guard
  covers *leading* flags, i.e. `--after`, not this. Do not expect a loud abort to catch
  a mis-set `accepts_force`. Note also that `--force` is NOT a complete "rebuild
  everything": the CONUS lithology weight matrix is exists-skipped and rebuilt only by
  `FORCE=1` → `--force-weights`, so a re-run after restaging lithology needs that too or
  ssflux is rebuilt on the old matrix, COMPLETED throughout. And **`TERMINAL_JOB_ID` may be
  colon-joined** because `submit_zonal_params.sh` fans out, so it names every merge job
  rather than the last-submitted one — truncating it to the first id would start the
  next stage while sibling params were still writing, with every job reporting
  COMPLETED.
- **`merged/<name>.csv` IS the gap-filled product — Guard 3 enforces it on disk.**
  PR #189 retired the `filled_` prefix: `merged/<name>.csv` is the single canonical,
  always-gap-filled per-HRU file, with the pre-fill copy preserved at
  `merged/_unfilled/<name>.csv`. Nothing checked that, and the convention silently
  rotted — until issue #211, gfv2 and tjc served the PRE-FILL half under the
  canonical name (2,009 and 23 NaN respectively) with the real values stranded in
  `filled_nhm_soil_moist_max_params.csv`. Guard 3
  (`tests/test_merged_products_ondisk.py`) fails on any surviving `filled_*` and on
  any NaN in a declared-fillable column; like Guard 2 it is data-root-gated and
  SKIPS in CI, so record it by SLURM job id. **Never run
  `scripts/migrate_filled_params.py` against a param whose `merged/<name>.csv` was
  rebuilt more recently than its `filled_` copy** — migration moves `filled_` OVER
  the canonical name, so on a freshly rebuilt param it overwrites the rebuild with
  stale data. That is why ssflux's legacy `filled_` copy was deleted rather than
  migrated after the #175 rebuild. Always dry-run first (the script defaults to it)
  and confirm the plan lists only the params you intend.
- **`params/prms/<prms_name>.csv` is a COPY of the filled `merged/` product, written by the
  last stage (`export_prms`).** One file per PRMS parameter, named as in
  `docs/HI_paramDB_DataDictionary.csv`; produced by `gfv2_params.prms_export` from the
  `prms.columns` declarations. Rules that are easy to break: it reads ONLY the filled
  `merged/<entry>.csv` (never `_unfilled/`) and raises on NaN; only `prms.columns` is
  exported, never `defects` or `provenance` (so ssflux's m² `hru_area` can't leak as PRMS
  acres); a PRMS name with two producing entries raises, and `prms.export: false` is what
  keeps `lulc_nalcms`/`nlcd`/`foresce` out in favour of `lulc_nhm_v11`; a missing merged
  file for an exportable entry raises (stricter than the fill, deliberately).
  `snarea_curve.csv` is NOT per-HRU — flat ascending values from the curve library via
  `library.flatten_prms_curve`, shared with `write_prms_netcdf`. "Fill is last" is now
  "`export_prms` is last, `fill` immediately before it" (manifest note + test). Anything
  that rewrites `merged/` obliges a re-run of the export. Guard 4
  (`tests/test_prms_export_ondisk.py`) is data-root-gated and SKIPS in CI — record it by
  SLURM job id. The README's covered/not-covered tables are generated by
  `scripts/build_prms_coverage_doc.py`; CI fails if they are stale.
- **`prms.provenance` is orthogonal to `fill_columns`, not a restatement of it.**
  `fill_columns` asks "is this KNN-interpolable?"; `prms.provenance` asks "is this a
  PRMS parameter?". All four quadrants exist — the elevation/slope/aspect stats are
  filled *and* not PRMS parameters, `op_flow_thres` is a PRMS parameter that was not
  filled. Do not collapse the two.
- **A `derived_columns:` output that is also in `fill_columns` makes a re-merge a
  prerequisite of the next fill sweep.** `slope`'s `hru_slope` and `aspect`'s
  `hru_aspect` are the two instances: `resolve_fill_plan` raises on a declared column
  the file does not have, so any fabric whose CSV predates the declaration needs a
  re-merge (`derive_zonal_params.py --mode merge --param <slope|aspect>`) first. Do
  not "fix" it by dropping the column from `fill_columns` — the rationale is not a
  silent-NaN risk. `run_fill_sweep` RE-DERIVES both columns from their declared
  sources (`mean` for `hru_slope`; `mean_sin`/`mean_cos` for `hru_aspect`) AFTER the
  KNN pass, overwriting whatever KNN wrote, so the shipped value is always a function
  of its (possibly interpolated) sources on every row, never an
  independently-interpolated one. The declaration's job is the raise itself:
  `resolve_fill_plan`'s raise is the only LOUD, OPERATOR-VISIBLE tripwire — at
  fill-sweep time, against a real merged CSV on a data root — for a fabric CSV that
  predates a `derived_columns:` block. It is not a CI-visible tripwire: Guard 2
  (`tests/test_params_index_ondisk.py`) is data-root-gated and SKIPS in CI, so this
  raise is the only backstop for THAT failure mode that is not itself gated into
  skipping. It does **not** cover the block being DELETED from the config — the
  column is still declared fillable and still on disk, so nothing raises, the
  re-derivation is silently skipped, and KNN becomes what *determines* a circular
  quantity (issue #201 reappearing on exactly the gap-filled HRUs). That second case
  is pinned in CI by
  `tests/test_params_index.py::test_the_two_derived_columns_are_still_declared`,
  which is pure YAML and does not skip.
