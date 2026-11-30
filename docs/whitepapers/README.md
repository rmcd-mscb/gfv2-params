# White papers

Quarto documents that explain parts of the parameter pipeline to colleagues.
They are not part of the mkdocs site (`mkdocs.yml` excludes this directory).

| Paper | Source | Rendered |
|---|---|---|
| Measuring surface-depression storage depth from 3DEP topography | `dprst_depth/dprst_depth.qmd` | `_output/dprst_depth/dprst_depth.html` |

## Rendering

The code cells read the gfv2r2 products from the data root and re-read 3DEP
tiles from `prd-tnm.s3.amazonaws.com`, so render on a compute node:

```bash
cd docs/whitepapers
srun -p cpu -A impd --time=01:00:00 --ntasks=1 --cpus-per-task=8 --mem=48G \
  pixi run -e paper --as-is quarto render dprst_depth/dprst_depth.qmd
```

The output is a single self-contained HTML file (figures embedded), so it can be
emailed or posted as-is.

The `paper` pixi environment (quarto + Jupyter + the full geo stack) has its own
solve group, so installing it never touches the `default` env that SLURM batches
use. Install it once with `pixi install -e paper`.

## Frozen results

`execute: freeze: auto` stores executed cell results under `_freeze/`, and
Quarto re-runs a document's cells only when **that `.qmd` file** changes. Edits
to a helper module (for example `dprst_depth/dprst_examples.py`) or to the data
do **not** invalidate the freeze. After changing either, delete the document's
freeze directory before rendering:

```bash
rm -rf _freeze/dprst_depth
```

## Layout

- `dprst_depth/dprst_examples.py`: helpers for the paper. They call the
  production `gfv2_params.dprst_depth` functions rather than re-implementing
  them. `read_example(comid)` re-reads the exact 3DEP window the gfv2r2 run used
  for one polygon.
- `dprst_depth/outline.md`: the planned outline for the full paper.
- `references.bib`: shared bibliography. Entries carrying `note = {VERIFY...}`
  were drafted from memory; check them before circulating.
- `dprst_depth/_data/` (gitignored): cached S3 re-reads for the flatness sample.
