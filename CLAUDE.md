# CLAUDE.md

Guidance for Claude Code in this repository. Long-form gotchas live in `docs/` and load
when you work on that area; the table below says which.

## What this is

PRMS/NHM hydrologic-model parameter generation. Given a watershed fabric of HRU
polygons, the pipeline computes parameters by running zonal statistics against
CONUS source rasters (DEM, soils, lithology, LULC, depression-storage). It runs
on a USGS HPC cluster under SLURM; production runs are CONUS-scale.

## Environment & commands

Environment is managed by **pixi** (config in `pyproject.toml` `[tool.pixi.*]`,
pinned in `pixi.lock`). The legacy `environment.yml`/`geoenv` conda env is a
deprecated fallback — do not add to it.

```bash
pixi install                     # materialise .pixi/envs/default from pixi.lock
pixi shell -e dev                # default + pytest, ruff, pre-commit
pixi run python scripts/foo.py   # one-off command in the default env
pixi run -e dev pytest tests/ -v # run the test suite
pixi run -e dev pytest tests/test_config.py::test_resolve_vpu_standard -v  # single test
pixi run data-root               # print data_root from base_config.yml (use in scripts/RUNME)
pixi run init-data-root          # scaffold the data directory tree
```

After editing `pyproject.toml` or `pixi.lock`, re-run `pixi install`.

- **Anything under `srun`/`sbatch` takes `pixi run --as-is`**, tests and SLURM batches
  alike: no lock check and no env mutation, so concurrent tasks never race on
  `.pixi/envs/.../conda-meta` (a full pytest run measured 56.6 s with it, 174.2 s
  without). The `pixi` binary must be on `PATH` at submit time, so `sbatch` from a shell
  with `~/.pixi/bin` on `PATH`.
- **Never run pytest on the HPC login node**: concurrent geo-library imports storm the
  shared filesystem and hang it. CI (`.github/workflows/ci.yml`) is the test gate;
  `py_compile` and import checks on the login node are fine.

```bash
srun -p cpu -A impd --time=00:30:00 --ntasks=1 --cpus-per-task=4 --mem=32G \
  pixi run -e dev --as-is pytest tests/ -q
```

- **`pre-commit run --all-files` only under `srun` at `--mem=64G`**: the `prettier` hook
  (mirrors-prettier `v4.0.0-alpha.8` on node v24.1.0) needs 16-64 GB for 17 small YAML
  files and is SIGKILLed on the login node. Targeted `--files a b c` runs are fine
  anywhere (prettier is scoped to `\.(yml|yaml)$`).

```bash
srun -p cpu -A impd --time=00:20:00 --ntasks=1 --cpus-per-task=4 --mem=64G \
  pixi run -e dev --as-is pre-commit run --all-files
```

- Docs preview: `pixi run -e docs docs-serve` (live-reload on `localhost:8000`); build:
  `pixi run -e docs docs-build` renders to `./site/`. Configuration: `mkdocs.yml`.

## Architecture

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the canonical source
covering: data-root layout (`input/` → `shared/` → `{fabric}/`), Part 1 vs
Part 2 split, the **orchestrator + builder + unified-config pattern** for the
4 pipeline stages, fabric profiles as the single source of truth (with the
per-key required-field table), and how to add a new pipeline step.

`slurm_batch/RUNME.md` is the step-by-step runbook (the CONUS-gfv2 happy path) — it opens
with a **Quick Start for Scientists** section (condensed copy-paste commands), then a
**Complete re-run for one fabric** section GENERATED from `configs/workflow/fabric_rerun.yml`
(do not hand-edit between its markers — `python scripts/build_workflow_doc.py` overwrites
them and CI fails on drift), then the full per-step reference. Optional steps are marked with `> **Optional:**` blockquotes; Step 4
leads with the wholesale `submit_zonal_params.sh` / `submit_depstor_params.sh` wrappers
(manual per-param commands are in a collapsed `<details>` block).
`slurm_batch/HPC_REFERENCE.md` holds the per-stage detail, alternate paths, and recovery;
`README.md` covers user-facing setup and usage.

## Read when relevant, not every session

| Working on | Read |
|---|---|
| Depression storage: dprst, endorheic, routing, dprst_depth, CONUS memory | `docs/gotchas-depstor.md` |
| Aggregation, `prms:` blocks, fill, merge, export, fabric re-runs | `docs/gotchas-products.md` |
| Data-root layout, builders, fabric profiles, adding a step | `docs/ARCHITECTURE.md` |
| Running or recovering a CONUS run | `slurm_batch/RUNME.md`, then `slurm_batch/HPC_REFERENCE.md` |
| Unfamiliar Python idiom | `docs/python-patterns.md` |
| Issue and PR workflow, triage checklist | `.amazonq/rules/workflow.md` |

## Working in this repo

- **AI assistant memory sync.** `.amazonq/rules/workflow.md` is the single source of
  truth for the issue+PR workflow, completed/upcoming issues, and repo facts (pixi tasks,
  CI, branch conventions). When either file is updated, sync the other: completed issues
  and new pixi tasks belong in both; code conventions belong only in `CLAUDE.md`; deep
  architectural gotchas belong only in `docs/gotchas-depstor.md` and
  `docs/gotchas-products.md`.
- **Triage a filed issue before working it**: verify its PREMISE, not just its
  `file:line` cites. The depstor classifier was rewritten repeatedly
  (#145 -> #152 -> #158 -> #161 -> #187), so issues filed against it go stale fast: 3 of 3
  triaged on 2026-08-04 were premise-void or resolved-by-design, and one proposed verbatim
  a design already rejected. The rejected designs are recorded in
  `docs/gotchas-depstor.md`; check them before implementing any "candidate fix", and
  re-measure any number a decision rests on rather than quoting it. Full checklist in
  `.amazonq/rules/workflow.md`.
- **Every code change needs a docs check.** Audit `docs/`, `README.md`, and
  `slurm_batch/RUNME.md` (and `HPC_REFERENCE.md`); update them on the same branch and surface findings
  before merge.
- **Atomic commits.** Split combined fixes into separate commits before pushing.
  If source changes exceed the original plan, lead the PR description with a
  scope-expansion callout.
- `*_legacy` paths (if any reappear) are retained for reference only — don't
  extend them. The two pre-PR-#37 stale working copies at the repo root
  (`_gfv2_params_legacy/`, `_create_lulc_params_legacy.py`) were deleted in
  PR closing #46.

### Code conventions

Repo-specific rules; uphold these when writing or reviewing code here. The long form of
the first four is in `docs/gotchas-products.md`.

- **Add a builder + a test together.** A new pipeline step is a builder module
  plus its DAG registration plus a config block, *and* a `tests/test_<builder>.py`
  (most builders have one — match the nearest existing test for style). Don't add
  a standalone script or YAML.
- **Every declared config entry needs a `prms:` block, and it is not optional.** Each
  emitted column goes in exactly one of `columns:` / `defects:` / `provenance:`;
  `processes:` is per column (`[]` for a parameter no pywatershed Process consumes).
  After editing one, run `python scripts/build_parameter_index.py`; CI fails on a stale
  `docs/parameter_index.md`. Guards 2-4 are data-root-gated and SKIP in CI: record their
  result by SLURM job id, never infer it from a green badge.
- **Bringing a fabric up to date is a COMPLETE re-run, not a staleness audit**
  (`./slurm_batch/submit_fabric_rerun.sh`, driven by `configs/workflow/fabric_rerun.yml`;
  two staleness detectors were built and withdrawn, #215 and #218). The depstor stack
  stays SPLIT around `dprst_depth` (#221); do not merge it back into one stage.
- **`merged/<name>.csv` IS the gap-filled product** (pre-fill copy in `merged/_unfilled/`);
  `params/prms/<prms_name>.csv` is a COPY of it written by `export_prms`, `prms.columns`
  only, never `defects` or `provenance`. Anything that rewrites `merged/` obliges a re-run
  of the export.
- **A `derived_columns:` output that is also in `fill_columns`** (`hru_slope`,
  `hru_aspect`) is RE-DERIVED from its filled sources after the KNN pass; do not drop it
  from `fill_columns`, and a fabric CSV that predates the declaration needs a re-merge.
- **`prms.provenance` is orthogonal to `fill_columns`, not a restatement of it.**
  `fill_columns` asks "is this KNN-interpolable?"; `prms.provenance` asks "is this a
  PRMS parameter?". All four quadrants exist — the elevation/slope/aspect stats are
  filled *and* not PRMS parameters, `op_flow_thres` is a PRMS parameter that was not
  filled. Do not collapse the two.
- **Paths and fabric inputs come from the profile, never hardcoded.** Read them
  with `require_config_key(...)` against the active fabric profile in
  `configs/base_config.yml`; use the `{data_root}`/`{fabric}`/`{vpu}`
  placeholders rather than literal paths.
- **Run `pixi run -e dev pre-commit run --all-files` before pushing.** CI is the
  test gate (not the head node) — open the PR and let it run `pytest`.
- **Add deps via `pyproject.toml`** (see its comment block for the conda-forge
  vs. pypi split), then `pixi install` — not the deprecated `environment.yml`.
- **Unfamiliar Python idiom?** See [`docs/python-patterns.md`](docs/python-patterns.md)
  for the 10 patterns this codebase uses repeatedly (future-annotations,
  placeholder strings, `require_config_key`, the `BUILDERS` dispatch table, etc.).
