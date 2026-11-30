"""Helpers for the dprst_depth white paper (docs/whitepapers/dprst_depth/).

Two jobs, both built on the PRODUCTION functions in `gfv2_params.dprst_depth`
rather than re-implementations, so every figure shows what the pipeline does:

- Synthetic DEMs (`bowl_dem`, `flatten`, `coarsen`) with closed-form answers,
  for illustrating the technique.
- `read_example(comid)`: re-read the exact 3DEP window the gfv2r2 run used for
  one dprst polygon and recompute every intermediate (filled DEM, depth field,
  flatness verdict, Hollister ring), for real examples.

The real-example path needs the data root and network access to
prd-tnm.s3.amazonaws.com, so render on a compute node (see README.md).
"""
from __future__ import annotations

import contextlib
import ctypes
import os
import sys
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import geopandas as gpd
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import rasterio
from matplotlib.colors import LightSource
from rasterio.transform import Affine
from scipy import ndimage

from gfv2_params.config import load_base_config
from gfv2_params.dprst_depth.compute import _interior_mask, _read_tile_window, open_tile_set
from gfv2_params.dprst_depth.sources import decode
from gfv2_params.dprst_depth.topo import (
    GDAL_HTTP_ENV,
    is_hydroflattened,
    lake_max_depth,
    volume_mean_depth,
)
from gfv2_params.dprst_depth.topo import depth_to_spill as _depth_to_spill

FABRIC = "gfv2r2"
M_TO_IN = 39.3701
SENTINEL = -9999.0
_LIBC = ctypes.CDLL(None)


@contextlib.contextmanager
def _quiet_stdout():
    """Silence stdout/stderr at both the Python and the file-descriptor level.
    RichDEM prints a 'No geotransform defined' warning (a Python print) for every
    in-memory array, which would otherwise land in the rendered paper."""
    sys.stdout.flush()
    sys.stderr.flush()
    saved = {fd: os.dup(fd) for fd in (1, 2)}
    with open(os.devnull, "w") as devnull, contextlib.redirect_stdout(devnull):
        for fd in saved:
            os.dup2(devnull.fileno(), fd)
        try:
            yield
        finally:
            _LIBC.fflush(None)  # RichDEM's C++ output is buffered; drain it into devnull first
            for fd, dup in saved.items():
                os.dup2(dup, fd)
                os.close(dup)


def depth_to_spill(dem, nodata=SENTINEL):
    """The production `topo.depth_to_spill`, with RichDEM's console chatter silenced."""
    with _quiet_stdout():
        return _depth_to_spill(dem, nodata=nodata)


def fabric_dir(fabric: str = FABRIC) -> Path:
    return Path(load_base_config()["data_root"]) / fabric / "depstor_rasters"


# --------------------------------------------------------------------------
# Synthetic DEMs
# --------------------------------------------------------------------------


def bowl_dem(
    n: int = 201,
    cell: float = 1.0,
    radius: float = 60.0,
    depth: float = 3.0,
    shape: str = "paraboloid",
    regional_slope: float = 0.01,
    notch_depth: float = 0.5,
    noise: float = 0.0,
    seed: int = 0,
):
    """A closed basin set into a tilted plane, with a notch cut in its downslope rim.

    Radial profile inside `radius`: paraboloid `z = -depth*(1-(r/R)^2)` or cone
    `z = -depth*(1-r/R)`, so the basin floor sits `depth` below the rim ring.
    A low raised rim (height `notch_depth`) surrounds the basin, broken by a
    notch on the downslope side, so water spills at the notch, not over the
    rim crest. Returns `(dem, transform, basin_mask)` with basin_mask = r < R.
    """
    rng = np.random.default_rng(seed)
    half = n * cell / 2
    x = (np.arange(n) + 0.5) * cell - half
    X, Y = np.meshgrid(x, -x)
    r = np.hypot(X, Y)
    t = np.clip(r / radius, 0, None)
    if shape == "paraboloid":
        basin = -depth * (1 - t**2)
    elif shape == "cone":
        basin = -depth * (1 - t)
    else:
        raise ValueError(shape)
    dem = np.where(t < 1, basin, 0.0)
    # rim berm with a notch on the +x (downslope) side
    berm = notch_depth * np.exp(-(((r - radius) / (0.08 * radius)) ** 2))
    notch = np.exp(-((np.arctan2(Y, X) / 0.15) ** 2))
    dem = dem + berm * (1 - notch)
    dem = dem - regional_slope * X  # plane tilts down toward +x
    dem = dem + 100.0 + noise * rng.standard_normal(dem.shape)
    transform = Affine(cell, 0, -half, 0, -cell, half)
    return dem.astype(np.float64), transform, t < 1


def flatten(dem: np.ndarray, basin_mask: np.ndarray, water_level: float) -> np.ndarray:
    """Hydro-flatten: every basin cell below `water_level` becomes exactly `water_level`."""
    out = dem.copy()
    wet = basin_mask & (dem < water_level)
    out[wet] = water_level
    return out


def coarsen(dem: np.ndarray, transform: Affine, factor: int):
    """Block-mean a DEM by an integer factor (a stand-in for a coarser product)."""
    n = (dem.shape[0] // factor) * factor
    d = dem[:n, :n].reshape(n // factor, factor, n // factor, factor).mean(axis=(1, 3))
    t = transform * Affine.scale(factor)
    return d, t


def mean_max_depth(dem, transform, basin_mask):
    """(mean V/A depth, max depth, volume m3) via the production depth_to_spill."""
    depth = depth_to_spill(dem, nodata=SENTINEL)
    cell_area = abs(transform.a * transform.e)
    v, _, mean_d = volume_mean_depth(depth, basin_mask, cell_area)
    return mean_d, float(depth[basin_mask].max()), v


# --------------------------------------------------------------------------
# Real gfv2r2 polygons
# --------------------------------------------------------------------------


@lru_cache(maxsize=1)
def provenance(fabric: str = FABRIC) -> gpd.GeoDataFrame:
    """The per-polygon provenance parquet the builder wrote (one row per dprst polygon)."""
    g = gpd.read_parquet(fabric_dir(fabric) / "dprst_depth_polygons.parquet")
    g["area_m2"] = g.area
    g["depth_in"] = g["dprst_depth_m"] * M_TO_IN
    return g


def _plan_row(comid: int, fabric: str = FABRIC) -> pd.Series:
    path = fabric_dir(fabric) / "dprst_depth_batches" / "_plan" / "dprst_polygons_tagged.parquet"
    df = pd.read_parquet(path, columns=["COMID", "candidates", "source_tiles"], filters=[("COMID", "==", comid)])
    if len(df) != 1:
        raise KeyError(f"COMID {comid}: {len(df)} plan rows")
    return df.iloc[0]


def tile_set_for(comid: int, source: str, fabric: str = FABRIC):
    """The ranked candidate the run actually read (`source` = its project, or '10m')."""
    row = _plan_row(comid, fabric)
    for enc in row["candidates"]:
        ts = decode(enc)
        if ts.project == source:
            return ts
    raise KeyError(f"COMID {comid}: source {source!r} not among its candidates")


@dataclass
class Example:
    comid: int
    row: pd.Series
    geom: object
    dem: np.ndarray  # float64, SENTINEL at void
    transform: Affine
    interior: np.ndarray
    filled: np.ndarray
    depth: np.ndarray
    flat: dict
    mean_m: float
    max_m: float
    hollister_max_m: float
    ring: np.ndarray
    mode_frac: float  # share of interior cells within 1 cm of the interior modal elevation

    @property
    def cell(self) -> float:
        return abs(self.transform.a)


def modal_fraction(values: np.ndarray, tol: float = 0.01) -> tuple[float, float]:
    """(fraction of values within `tol` of the modal cm-bin, that modal elevation)."""
    v = values[np.isfinite(values)]
    if v.size == 0:
        return float("nan"), float("nan")
    bins = np.round(v / tol).astype(np.int64)
    uniq, counts = np.unique(bins, return_counts=True)
    mode = uniq[np.argmax(counts)] * tol
    return float(np.mean(np.abs(v - mode) <= tol)), float(mode)


def read_example(comid: int, fabric: str = FABRIC) -> Example:
    """Re-read the 3DEP window the run used for `comid` and recompute everything."""
    g = provenance(fabric)
    row = g.loc[g["COMID"] == comid].iloc[0]
    geom = row.geometry
    ts = tile_set_for(comid, row["source"], fabric)
    with rasterio.Env(**GDAL_HTTP_ENV), open_tile_set(ts) as vrt:
        dem, transform = _read_tile_window(vrt, geom)
    dem = dem.astype(np.float64)
    interior = _interior_mask(dem, transform, geom)
    depth = depth_to_spill(dem, nodata=SENTINEL)
    filled = np.where(dem == SENTINEL, np.nan, dem + depth)
    vals = dem[interior]
    flat = is_hydroflattened(vals)
    _, _, mean_m = volume_mean_depth(depth, interior, abs(transform.a * transform.e))
    ring = ndimage.binary_dilation(interior, iterations=2) & ~interior & (dem != SENTINEL)
    return Example(
        comid=comid,
        row=row,
        geom=geom,
        dem=dem,
        transform=transform,
        interior=interior,
        filled=filled,
        depth=depth,
        flat=flat,
        mean_m=float(mean_m),
        max_m=float(depth[interior].max()) if interior.any() else float("nan"),
        hollister_max_m=float(lake_max_depth(dem, interior, transform)),
        ring=ring,
        mode_frac=modal_fraction(vals)[0],
    )


# --------------------------------------------------------------------------
# Plotting
# --------------------------------------------------------------------------


def _extent(transform: Affine, shape) -> list[float]:
    """imshow extent in metres relative to the window's upper-left corner."""
    h, w = shape
    return [0, w * abs(transform.a), -h * abs(transform.e), 0]


def _outline(ax, geom, transform):
    x0, y0 = transform.c, transform.f
    polys = getattr(geom, "geoms", [geom])
    for p in polys:
        for ring in [p.exterior, *p.interiors]:
            xs, ys = ring.xy
            ax.plot(np.asarray(xs) - x0, np.asarray(ys) - y0, color="k", lw=0.8)


def hillshade(dem: np.ndarray, cell: float) -> np.ndarray:
    d = np.where(dem == SENTINEL, np.nan, dem)
    d = np.where(np.isnan(d), np.nanmean(d), d)
    return LightSource(azdeg=315, altdeg=45).hillshade(d, dx=cell, dy=cell, vert_exag=3)


def plot_example(ex: Example, title: str | None = None):
    """Four panels: DEM+hillshade, depth-to-spill, interior elevation histogram, transect."""
    dem = np.where(ex.dem == SENTINEL, np.nan, ex.dem)
    ext = _extent(ex.transform, dem.shape)
    fig, axes = plt.subplots(1, 4, figsize=(15, 3.8), gridspec_kw={"width_ratios": [1, 1, 0.8, 1.2]})

    ax = axes[0]
    ax.imshow(hillshade(ex.dem, ex.cell), cmap="gray", extent=ext)
    im = ax.imshow(dem, cmap="terrain", alpha=0.55, extent=ext)
    _outline(ax, ex.geom, ex.transform)
    fig.colorbar(im, ax=ax, shrink=0.8, label="elevation (m)")
    ax.set_title("DEM + NHD polygon")

    ax = axes[1]
    dd = np.where(ex.depth > 0, ex.depth, np.nan)
    vmax = float(np.nanmax(dd)) if np.isfinite(dd).any() else 0.01  # a flat polygon has no depth
    im = ax.imshow(dd, cmap="Blues", extent=ext, vmin=0, vmax=vmax)
    _outline(ax, ex.geom, ex.transform)
    fig.colorbar(im, ax=ax, shrink=0.8, label="depth to spill (m)")
    ax.set_title("filled − raw")

    ax = axes[2]
    vals = ex.dem[ex.interior]
    ax.hist(vals - np.nanmin(vals), bins=60, color="0.4")
    ax.set_xlabel("interior elevation − min (m)")
    ax.set_ylabel("cells")
    ax.set_title(f"range {ex.flat['range']:.3f} m, {100 * ex.mode_frac:.0f}% at mode")

    ax = axes[3]
    r, c = np.unravel_index(np.nanargmax(np.where(ex.interior, ex.depth, -1)), ex.depth.shape)
    xs = np.arange(dem.shape[1]) * ex.cell
    ax.plot(xs, dem[r], color="saddlebrown", lw=1, label="raw DEM")
    ax.plot(xs, ex.filled[r], color="tab:blue", lw=1, ls="--", label="filled (spill level)")
    inside = ex.interior[r]
    ax.fill_between(xs, np.nanmin(dem[r]), np.nanmax(dem[r]), where=inside, color="0.9", zorder=0, label="polygon")
    ax.set_xlabel("distance along row through deepest cell (m)")
    ax.set_ylabel("elevation (m)")
    ax.legend(fontsize=7, loc="best")

    row = ex.row
    fig.suptitle(
        title
        or (
            f"COMID {ex.comid} — {row['ftype']}, {row['resolution']} ({row['source']}), "
            f"{row['area_m2'] / 1e4:.1f} ha — method: {row['method']}, "
            f"shipped {row['depth_in']:.1f} in"
        ),
        fontsize=10,
    )
    fig.tight_layout()
    return fig


def plot_synthetic(dem, transform, basin_mask, title="", ax_row=None):
    """Three panels for a synthetic DEM: DEM, depth to spill, centre transect."""
    depth = depth_to_spill(dem, nodata=SENTINEL)
    filled = dem + depth
    ext = _extent(transform, dem.shape)
    if ax_row is None:
        fig, ax_row = plt.subplots(1, 3, figsize=(12, 3.5))
    else:
        fig = ax_row[0].figure
    ax_row[0].imshow(hillshade(dem, abs(transform.a)), cmap="gray", extent=ext)
    im = ax_row[0].imshow(dem, cmap="terrain", alpha=0.55, extent=ext)
    fig.colorbar(im, ax=ax_row[0], shrink=0.8, label="m")
    ax_row[0].contour(basin_mask, levels=[0.5], colors="k", linewidths=0.7, extent=[ext[0], ext[1], ext[3], ext[2]])
    ax_row[0].set_title(f"{title} DEM")
    im = ax_row[1].imshow(np.where(depth > 0, depth, np.nan), cmap="Blues", extent=ext, vmin=0)
    fig.colorbar(im, ax=ax_row[1], shrink=0.8, label="m")
    ax_row[1].set_title("depth to spill")
    r = dem.shape[0] // 2
    xs = np.arange(dem.shape[1]) * abs(transform.a)
    ax_row[2].plot(xs, dem[r], color="saddlebrown", label="raw DEM")
    ax_row[2].plot(xs, filled[r], color="tab:blue", ls="--", label="filled")
    ax_row[2].set_xlabel("m")
    ax_row[2].legend(fontsize=7)
    ax_row[2].set_title("centre transect")
    return fig


# --------------------------------------------------------------------------
# Sample diagnostic: how flat is the interior of polygons the run "measured"?
# --------------------------------------------------------------------------

SAMPLE_GROUPS = {
    "measured 1 m LakePond": lambda g: (g.method == "measured") & (g.resolution == "1m") & (g.ftype == "LakePond"),
    "measured 1 m SwampMarsh": lambda g: (g.method == "measured") & (g.resolution == "1m") & (g.ftype == "SwampMarsh"),
    "regional_fill 1 m": lambda g: (g.method == "regional_fill") & (g.resolution == "1m"),
}


def modal_sample(n: int = 150, seed: int = 7, n_threads: int = 8, cache: Path | None = None) -> pd.DataFrame:
    """Re-read a random sample of polygons per group and record interior flatness.

    `n` polygons for the measured-LakePond group, `n // 3` for the others.
    Cached to `cache` (parquet) because each read goes to S3.
    """
    from concurrent.futures import ThreadPoolExecutor

    if cache is not None and Path(cache).exists():
        return pd.read_parquet(cache)
    g = provenance()
    todo = []
    for name, sel in SAMPLE_GROUPS.items():
        k = n if name.startswith("measured 1 m LakePond") else n // 3
        todo += [(name, int(c)) for c in g[sel(g)].sample(k, random_state=seed)["COMID"]]

    def one(item):
        name, c = item
        try:
            ex = read_example(c)
        except Exception as e:  # noqa: BLE001 -- a failed read is reported, not fatal
            return dict(group=name, COMID=c, error=repr(e)[:200])
        r = ex.row
        return dict(group=name, COMID=c, area_ha=r.area_m2 / 1e4, shipped_m=r.dprst_depth_m,
                    recomputed_m=ex.mean_m, max_m=ex.max_m, range_m=ex.flat["range"],
                    mode_frac=ex.mode_frac, error=None)

    with ThreadPoolExecutor(n_threads) as pool:
        df = pd.DataFrame(list(pool.map(one, todo)))
    if cache is not None:
        Path(cache).parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(cache, index=False)
    return df


__all__ = [
    "FABRIC",
    "M_TO_IN",
    "Example",
    "bowl_dem",
    "coarsen",
    "fabric_dir",
    "flatten",
    "mean_max_depth",
    "modal_fraction",
    "modal_sample",
    "plot_example",
    "plot_synthetic",
    "provenance",
    "read_example",
    "tile_set_for",
]
