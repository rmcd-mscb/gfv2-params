# Depression-storage gotchas

Hard-won rules for the depstor pipeline (dprst, endorheic classifier, routing,
dprst_depth, CONUS-scale memory); violating them silently corrupts outputs.
Moved verbatim out of `CLAUDE.md` on 2026-10-24 so it loads only when needed; `CLAUDE.md` points here. Edit the rules here, nowhere else.

- **The dprst/on-stream split is driven by the MODEL's own segment network.**
  `segment_wbody` promotes a waterbody to on-stream iff an `nsegment` from the
  fabric's `segments_gpkg` intersects it with **positive length** (a zero-length
  shoreline graze does not count — 3.1% of candidate pairs CONUS-wide). This asks
  "is it on the network the model routes?", not "is it on the NHD network": NHD's
  network is far finer, and a waterbody NHD routes but the model does not had no
  representation at all. `segment_wbody` runs at **STEP_ORDER position 3**, ahead
  of `waterbody` (whose BurnAdd overlap guard consumes its output) and
  `wbody_connectivity`, and writes `segment_waterbody_comids.parquet` (registered
  key `segment_wbody_comids`). Consequences that are deliberate: a segment
  collinear with a shoreline promotes, and a segment **terminating inside** a
  waterbody promotes, so NHD's inflow-AND-outflow discrimination is gone and the
  **endorheic subtraction is what still demotes terminal lakes**.
  There are **three consumers** of `segment_wbody_comids − endorheic_comids`:
  `wbody_connectivity` (required primary on-stream source, applying the two
  unchanged subtractions — `endorheic` and the Playa/Ice Mass guardrail),
  `waterbody` (the BurnAdd overlap guard — reads the raw pre-endorheic
  `segment_wbody_comids`, a deliberately conservative superset, since it runs
  before `endorheic` and can't see the demotion), and `dprst_depth` (reconstructs
  the dprst polygon set via `topo.load_fabric_dprst_polygons(onstream_comids=...)`
  on both the in-process and SLURM `--plan` paths, so it computes depths for the
  SAME polygon set `dprst_binary.tif` uses, not a divergent NHD-derived one).
  NHD flowline topology (`nhd_flowlines` WBAREACOMI, `nhd_flowthrough`,
  `nhd_topology`) is retained as an **opt-in comparison union**: the profile keys
  are commented out on every fabric, and `wbody_connectivity` logs a
  `COMPARISON MODE` warning if it ever sees one present. Because they are opt-in,
  the "`nhd_topology` must run before both `nhd_flowlines` and `nhd_flowthrough`"
  ordering constraint now applies only to that comparison path — a normal depstor
  run stages none of the three. If `drains_to_dprst` over-extends into humid
  open-drainage basins, fix the **classifier** (which waterbodies are on-stream)
  — never add a cap or tuning knob to routing. A cap cannot distinguish a
  legitimately large endorheic basin from a spurious one and damages the correct
  cases.
- **Depstor template/fdr come from a fabric-bounds clip** of `fdr.vrt`
  (`scripts/clip_shared_to_fabric.py`), not CONUS VRTs or per-VPU tiles. The
  clip must come from the hydrology lattice (`fdr.vrt`/`twi.vrt`); `elevation.vrt`
  is on the offset DEM lattice and `carea_map` requires `template ≡ twi`
  alignment. `fdr.vrt` is the **official NHDPlus V2 `FdrFac`** (NHDPlus HydroDEM:
  stream-burned + walled + depression-filled **everywhere except at NHDPlus's own
  sinks**). It is **not** fully drainage-enforced: it contains exactly **15,262
  code-0 (terminal) cells**, and **15,693 of the 15,728** sinks in NHDPlus's own
  `Sink.shp` (99.8%) land on one — i.e. the FDR's code-0 cells *are* the NHD sink
  set. NHDPlus leaves those sinks unfilled *by design* — that is what a sink is. The
  "FDR code-0 warnings" noted during issue #145 **are that sink set**, and they
  are now the primary signal of the endorheic dprst classifier: a waterbody is
  depression storage iff its water's terminus lies inside itself
  (`gfv2_params.endorheic`, Signal A) — *not* the opt-in richdem `Fdr_hydrodem`
  from `compute_dem_derivatives.py`. `d8_routing` already treats code 0 as a
  terminus, so the classifier and the router read the same grid and agree by
  construction. See `docs/ARCHITECTURE.md`,
  `docs/superpowers/specs/2026-07-12-endorheic-dprst-classifier-design.md`, and
  issue #147 (depression-respecting FDR investigation) for the provenance/tradeoff.
  **The #147 A/B has now been run** (VPU 16, `slurm_batch/ab_drains_to_dprst.batch`):
  `drains_to_dprst` land coverage is 0.4401 under the production FdrFac vs 0.4388
  under a breached DEM — a 0.3% difference — while a richdem **fill-all** on the same
  DEM gives 0.8079, nearly double, inflating 1,009 of 2,605 depressions by >2x and 411
  by >10x. So the fill pathology #147 feared is real but **we are not exposed to it**:
  stream-burning and walling already give water defined exits, so the FdrFac behaves
  like a depression-respecting DEM. Do not swap the FDR chasing contributing-area
  magnitude — there is nothing to win. (Open sub-question: production and breach agree
  on the total but disagree on *attribution*, reshuffling 31% of contributing area
  between depressions, 415 of them by >2x. Which is correct is not decided by that
  A/B.) Note also that `Fdr_breached` sets `BREACH_FILL=True` and therefore has **no
  interior code-0 cells**, so it can never serve as an endorheic-classifier input —
  Signal A would go silently dark.
- **Endorheic demotion is a STRICT SUBTRACTION, and its input is the FDR — not a
  vector sink file.** `wbody_connectivity` subtracts an endorheic COMID set from
  the on-stream union; the subtraction can only ever remove COMIDs, never add
  one. Signal A ("terminus-inside-itself") reads the FDR's code-0 cells and runs
  `d8_routing`'s own kernel, so the classifier and the router agree by
  construction. **Do not** substitute a vector sink file for the FDR grid — not
  `input/nhd/NHD_sink_points.gpkg`, not any other point layer. A point layer is a
  lossy *shadow* of the grid the router actually reads: Signal A must agree with
  `d8_routing` by construction, and it can only do that by reading the same FDR.
  (A hand-curated `NHD_sink_points.gpkg` was rejected during design for dropping
  `PURPCODE 1`, "BurnLineEvent network end" — exactly the class that marks terminal
  lakes — and so containing **0 sinks inside Great Salt Lake**. That specific file
  has since been replaced with a near-complete copy of `Sink.shp`, so **do not
  re-derive the prohibition from its current contents**; the architectural reason
  above is what stands.) Stage the authoritative sinks from source via
  `gfv2_params.download.nhd_burn_components` — they are provenance for
  BurnAddWaterbody, deliberately unread by any classifier. Likewise, do not substitute
  `input/nhd/closed_huc12.gpkg` — an incomplete extract (**23** type-C HUC12s in
  the Great Basin vs **141** in the full WBD; it resolves 1 of the 10 classic
  terminal lakes where the full WBD resolves 5). Stage via
  `gfv2_params.download.wbd_huc12`. Containment tests use **majority-area**,
  never `intersects` (a zero-interior-overlap boundary touch returns `True` —
  Eagle Lake and Middle Alkali Lake graze closed basins at frac = 0.000) and
  never `within` (it **drops Great Salt Lake**, which spills 1.1% into a
  neighbouring HUC12 at frac = 0.989). Separately, the BurnAddWaterbody overlap
  guard in `waterbody`'s `merge_burn_add` models **8-connected raster adjacency,
  not vector intersection** — `clump_regions` merges 8-connected cells, so two
  polygons ~42 m apart on a 30 m grid can clump-merge without vector-intersecting.
  If a BurnAdd polygon lands in the same clump as an on-stream waterbody,
  `regions_touching_mask` would delete the whole clump, silently destroying the
  BurnAdd playa's depression area — so the guard buffers by `cell_size *
  sqrt(2)` and **raises** instead of silently dropping it. That clump membership
  is **transitive**, and the guard must walk it: BurnAdd → already-dprst waterbody
  → on-stream waterbody is ONE region, so testing only a BurnAdd's *direct*
  neighbours misses the chain. Do **not** "simplify" it back to a direct
  neighbour test on the reasoning that merging into an already-dprst neighbour is
  harmless — being dprst *by COMID* does not mean a waterbody's *region* survives
  the on-stream exclusion, which is exactly what the Great Salt Lake / COMID
  10273192 marsh case demonstrates. (Inert on today's CONUS layer: the 1,658
  BurnAdd polygons pull in 113 waterbodies, the walk closes after one hop, and
  none of them is on-stream.)
- **Endorheic demotion alone does not fix the CONUS dprst product — the
  region-level on-stream exclusion still vetoes it.** `clump_regions` labels
  8-connected waterbody components, and `regions_touching_mask` excludes a
  WHOLE region from `dprst` if any one cell touches the on-stream mask. The
  Great Salt Lake (4,369 km², correctly demoted to dprst by `endorheic`) is
  8-connected to a 49.1 km² SwampMarsh (COMID 10273192) whose water flows INTO
  the lake and is correctly left on-stream — so without a fix, that one
  marsh's on-stream status vetoed the entire merged region, silently
  excluding all 4,854,156 Great Salt Lake cells from depression storage even
  though `connected_wbody.tif` no longer contains it. The fix:
  `wbody_connectivity` rasterizes a SECOND mask, `endorheic_wbody.tif` (the
  FULL endorheic set, regardless of on-stream status), and `dprst.py` exempts a
  waterbody's own cells from the region-level exclusion wherever
  `endorheic_wbody == 1 AND connected_wbody != 1 AND wbody_binary == 1`. All
  three terms are load-bearing: direct hydrologic evidence (terminus-inside-itself)
  overrides the clump proxy, but ONLY for the waterbody's own not-on-stream cells
  — a cell that is itself on-stream (the marsh) always stays excluded — and only
  where `waterbody` already calls it a waterbody, since `endorheic_wbody` is
  rasterized from a raw, unfiltered read of the gpkg and would otherwise reinstate
  the 2 Mt Shasta Ice Mass COMIDs that `waterbody` deliberately dropped (a glacier
  is not depression storage; this preserves `dprst ⊆ wbody_binary`). Runs before
  the impervious carve and land mask so both still apply to recovered cells.
  Deliberately narrower than a global per-cell on-stream carve, which was
  considered and rejected — dropping the `endorheic_wbody` term alone *is* that
  carve, and it would recover a further ~7,403 km² (gfv2, measured 2026-08-04; the figure moves with each dprst cascade rebuild — 9,177 km² on the segment-driven gfv2_dev — so re-measure rather than trusting a quoted value) of non-endorheic waterbodies
  whose clump merely abuts an on-stream feature (reproduce with
  `scripts/diagnose/measure_global_carve.py`); those must keep the unexempted
  clump behaviour exactly, which is what `drains_to_dprst` over-extension
  #145/#158/#161 fixed. `endorheic_wbody` is **required**, not optional:
  `wbody_connectivity` always writes it alongside `connected_wbody`, so having one
  without the other is always a *stale output directory*, never a legitimate
  configuration — treating it as "exemption off" is exactly how a `--from dprst`
  rebuild would silently re-emit the pre-fix product (all 4,854,156 Great Salt Lake
  cells back out of dprst, exit code 0). `dprst` fails loud instead.
- **`BurnAddWaterbody` is NOT a sink layer.** It is every waterbody NHDPlus added
  to the DEM burn; only the rows with a sink `PurpCode` (4 Playa, 5/8 closed
  lake) are sinks and become depression area. VPU 01 ships **702 NULL-`PurpCode`
  rows against ZERO sinks in its own `Sink.shp`** — 503 of them on-network,
  including StreamRiver and CanalDitch FCodes — so merging the layer wholesale
  turns canals and river reaches into depression storage.
  `download/nhd_burn_components.py` keeps only the sink-purpose rows and takes
  `FTYPE` from **`FCODE`**, not `PurpCode` (`PurpCode` 5 spans both Playa and
  SwampMarsh, and a Playa mislabelled LakePond loses force-dprst). A populated
  unrecognised `PurpCode`, or a retained conveyance `FTYPE`, raises.
- **An empty endorheic table is a legitimate result, not a failure.** A domain
  with no closed basin (`tjc`, Texas-Gulf) has no endorheic waterbody, and the
  `endorheic` step lives in the fabric-independent depstor config, so raising on
  a zero-row result bricks that fabric's whole DAG. Protection against a
  *silently* empty result lives in the optional per-fabric
  `min_endorheic_comids` profile floor (gfv2: 100), not in a blanket raise.
  **The floor must be enforced at the CONSUMING end (`wbody_connectivity`), not
  only in the `endorheic` builder that writes the table** — `--from
  wbody_connectivity` (the documented cascade-rebuild recipe) leaves `endorheic`
  out of the run list, and `_hydrate_existing_outputs` then pulls its table off
  disk with no validation at all. A guard that lives only in the producing
  builder never executes on the exact path operators actually use. The floor also
  applies **per signal**, not just to the union: Signal B dominates by COUNT (543
  of 818 CONUS demotions) while Signal A carries almost all the demoted AREA, so a
  total Signal-A collapse still clears a count-based floor while ~75% of the
  demoted area silently vanishes. The same both-ends contract applies to
  `min_onstream_comids`, the floor on the `segment_wbody` COMID count (gfv2
  30000 against 48,529 measured; oregon 500 against 770).
- **On-stream waterbodies are traversal barriers in `routing`.** Land upslope
  of an on-stream (non-dprst) waterbody is captured by that waterbody's
  stream/lake routing and must not be attributed to a downstream depression —
  `routing` stops a cell's D8 trace at the first on-stream waterbody cell it
  hits, before it can reach a dprst pour-point. The barrier set is the full
  `onstream` mask (no size filtering); the fix is a strict subtraction that
  can only reduce `drains_to_dprst` coverage, never increase it.
- **`sro_to_dprst_perv`/`sro_to_dprst_imperv` are same-HRU-restricted via a
  raster intersection, not gdptools.** `same_hru_drains` computes
  `drains_to_dprst_hru == hru_id` (both int32, per-cell) to build
  `drains_perv_binary.tif`/`drains_imperv_binary.tif`, replacing the old plain
  `intersect` — because it's a per-cell reached-HRU-vs-own-HRU test that
  gdptools' partial-pixel zonal weighting cannot express. The per-HRU COUNT
  aggregation downstream still uses gdptools as normal. This reproduces the
  legacy `Con(rSro == hru)` (`docs/0b_TB_depr_stor.py:214`). `drains_to_dprst`
  itself (from `routing`) stays HRU-agnostic — only the `sro_to_dprst_*`
  ratios get the same-HRU restriction.
- **Land masking.** Every depstor raster is masked against `land_mask.tif` (HRU
  fabric rasterised by the `landmask` step). Never use hydro-DEM nodata or FDR
  as a land mask.
- **Impervious is carved from dprst per-cell, never whole-region.** A waterbody
  clump is depression storage unless it is *on-stream* (touches the NHD-connected
  mask); impervious cells are masked out of `dprst` cell-by-cell in
  `depstor_builders/dprst.py` (restoring the ArcPy `getDprst` "outside of
  impervious zones" behavior). Do NOT restore an imperv `regions_touching_mask`
  exclusion — one impervious pixel would then drop a whole multi-km² waterbody
  (a regression that falsely excluded ~16,800 km² CONUS-wide). The
  imperv/dprst/perv cell partition must stay disjoint (no double-count). The
  `imperv` 50% threshold (`VALUE > 50`) is a land-classification lever (which
  NLCD cells are impervious), decoupled from dprst exclusion by the per-cell
  carve — it is **not** a knob for limiting over-exclusion.
- **WhiteboxTools cannot read LZW + `predictor=2` GeoTIFFs** — it silently
  corrupts them. Never pass `predictor=2` rasters to WBT subprocesses.
- **Every dprst_depth DEM window goes through `topo.read_padded`, never a bare
  `vrt.read(window=...)`.** rasterio clips a non-boundless read to the dataset
  but `window_transform(window)` describes the UNCLIPPED window, so a window
  overhanging a tile's left/top edge came back misregistered by the overhang
  (mean 788 m on gfv2r2) with no error, and one wholly outside came back empty
  and crashed `np.gradient` (942 "compute errors", #223). `WarpedVRT` forbids
  `boundless=True`; `read_padded` pads with the -9999 sentinel instead. All
  3DEP reads also use `topo.GDAL_HTTP_ENV`: without an HTTP timeout, seven
  array tasks sat ~6.9 h on stalled sockets. Figures measured from
  `logs/diag_gradient/` in the repo checkout (not the HPC data root); see
  `docs/superpowers/plans/2026-09-19-dprst-depth-real-tile-inventory.md` for
  the reproduction and the tile-inventory follow-on.
- **dprst_depth sources come from the staged real 3DEP tile inventory, never
  WESM footprints.** WESM workunit footprints were convex hulls (to fit login-
  node memory) and hulls invent coverage: on gfv2r2, 67.8% of "multi-tile"
  polygons were one tile cell under 2+ project hulls, and a HEAD probe found
  61% of those had ONE real tile and 15% NONE. `input/3dep/dem_1m_tile_
  inventory.parquet` holds every published tile with its header extent;
  `sources.tag_and_assign` (shared by builder and planner) ranks per-polygon
  tile sets by (covers window, QL, newest collect_end, project). WESM is read
  geometry-free, for QL/dates only. The inventory is a SNAPSHOT: re-staging
  obliges a dprst_depth re-run of every fabric. A tile set is one project in
  ONE UTM zone (`sources.rank_candidates` groups by it) because a single VRT
  can't coherently represent two CRSs — but do NOT assume a heterogeneous set
  that slips through makes `gdal.BuildVRT` return `None` or raise on its own:
  by DEFAULT it silently SKIPS any key it can't open or that disagrees with
  the rest and returns a mosaic of whatever's left, with no error at all
  (verified with a real UTM 14N + UTM 15N pair, and separately with a
  good-key + DNS-failing-key pair, and a good-key + 404-key pair — all three
  produce a working partial VRT). `open_tile_set` therefore builds with
  `gdal.BuildVRTOptions(strict=True)` so any unopenable or heterogeneous
  source is FATAL instead (#223 round 2, I1) — a set whose keys all open and
  agree builds exactly as before. `tiling.tile_set_groups` groups polygons by
  their assigned primary tile set (one polygon, exactly one set — no
  cross-polygon component-chaining); `compute.run_batch` opens each set ONCE
  and runs sets concurrently on a thread pool, walking a polygon's remaining
  ranked candidates when its primary source PERMANENTLY yields no valid
  interior or a PERMANENT read/open error (404/403, an unreadable object, a
  heterogeneous `BuildVRT` mosaic), ending at the 10 m seamless tile. The old
  hull-driven transitive tile-key chaining could span >4,000 tiles in one
  component and left two array tasks with ~16,000/~12,000 fallback polygons
  each, running past 24 h against a 34-minute median — gone now that each
  polygon resolves to exactly one primary set. **A TRANSIENT failure is not
  evidence a source is unusable and must never advance the candidate walk**
  (`compute._classify_error_chain` — classifies an exception's WHOLE
  `__cause__`/`__context__` chain, not just its own message, into
  `"transient"`/`"permanent"`/`"unknown"`; a network failure surfacing at
  OPEN time comes through with a directly classifiable "CURL error: Could
  not resolve host: ..."/"HTTP response code: 404" in the chain — verified
  against real GDAL 3.12.3/rasterio 1.5.0). **Correction (#223 round 3
  review, CRITICAL C-A):** a network failure surfacing DURING a per-polygon
  READ on an ALREADY-OPEN set is NOT the same shape — it comes through as a
  generic `RasterioIOError('Read failed. See previous exception for
  details.')` wrapping `CPLE_AppDefinedError`s like "IReadBlock failed
  .../TIFFReadEncodedTile ...; got 0 bytes, expected N", verified to carry
  **no HTTP/curl text at all**, for a 503, a connection reset, AND a 404
  alike — `_classify_error_chain` correctly reads that as `"unknown"`, not
  permanent, and `_retry_compute_one` disambiguates it via
  `_reclassify_unknown_read_failure` (probe each key; if every key is
  healthy, an independent fresh open+re-read of the SAME window — a
  reproducible failure there, or an explicit signal on retry, is what
  finally calls it permanent) rather than defaulting to permanent, which is
  exactly what silently demoted a polygon mid-read pre-round-3. DNS
  resolution failures, connect failures, timeouts, connection resets/
  receive failures/empty replies, SSL handshake errors, and HTTP 0/408/429/
  5xx are retried on the SAME source with bounded exponential backoff +
  jitter (`compute._RETRY_ATTEMPTS`/`_backoff_delay`, 6 attempts, gaps
  4/8/16/32/60s summing to ~2 minutes of BACKOFF, with GDAL's OWN retry
  layer disabled for these attempts via `compute._IN_PROCESS_RETRY_ENV` so
  OUR loop — not GDAL's — owns the RETRY COUNT: measured directly, a
  single read attempt under a persistent 503 with GDAL's own
  `GDAL_HTTP_MAX_RETRY=5` left in place took ~188s, which would have made
  the "~2 minute" budget really `_RETRY_ATTEMPTS * ~188s` (#223 round 3,
  M-D). **That "~2 minutes" is real only for a FAST-FAILING error** (DNS,
  connection-refused, an HTTP status response) — `GDAL_HTTP_TIMEOUT`
  (60s)/`_CONNECTTIMEOUT` (30s)/`_LOW_SPEED_TIME`+`_LIMIT` (30s under
  1000 B/s) still apply PER REQUEST even with GDAL's retry layer off, so a
  HANG-type failure (a trickling/non-responding connection, as opposed to
  one that fails outright) can still cost ~60-90s per attempt, and one
  attempt can involve more than one underlying HTTP request — the
  realistic worst case for a hang is TENS OF MINUTES per set/polygon
  (#223 round 4 review, MINOR M2). Jitter matters, not just the retry
  count, because every thread of every SLURM task can start within the
  same second), both
  at the tile-set OPEN and at a per-polygon read (`_retry_compute_one`).
  Every OTHER 4xx besides 408/429 is PERMANENT (#223 round 3, I-C) — round
  2 treated any `CPLE_HttpResponseError` as transient unless it named
  404/403, which wrongly retried-then-deferred-then-permanently-failed a
  400/401/410/416. A multi-key `BuildVRT` failure carries NO classifiable
  cause on its own — `gdal.GetLastErrorMsg()` is EMPTY there even under
  real GDAL (verified for an all-DNS and an all-404 key list) — so
  `open_tile_set` probes EVERY key (transient if any failing key is
  transient, permanent only if all are — #223 round 3, M-B) and chains the
  representative exception as `__cause__` (#223 round 2, C1); without it, a
  multi-key set's DNS failure classified PERMANENT, QUIETER than the
  original bare-`RuntimeError` bug it replaced. **Every probe/re-open
  clears GDAL's OWN `/vsicurl/` cache first** (`compute._clear_vsicurl_
  cache`, #223 round 4 review, CRITICAL R3-C1) — without it, a probe or a
  "fresh" re-open reuses the file's CACHED, pre-outage headers and reports
  "healthy" even while the network is still down, so an outage that
  PERSISTS through reclassification (not just one that already cleared)
  was still silently demoted: reproduced directly (job-equivalent probe,
  2026-09-21), the reclassification itself reported "resolved to PERMANENT
  via probe/reproduction" while the outage was ongoing. **If every key
  probes healthy** (#223 round 3, I-A), the OLD fallback to `BuildVRT`'s
  own generic "Can't open <url>." was ALSO wrong — that shape is exactly
  what an outage ending BETWEEN the `BuildVRT` attempt and the probe looks
  like, so it's now treated as a "buildvrt race window" (transient,
  retries the build) UNLESS `BuildVRT`'s own message names a concrete
  permanent condition, checked two ways (#223 round 4 review, IMPORTANT
  R3-I1): a message matching the marker `"gdalbuildvrt does not
  support"` (covers heterogeneous projection, band COUNT, and band DATA
  TYPE alike — narrower wording that named only "heterogeneous
  projection" wrongly called the other two transient, since `strict=True`
  rejects them the SAME deterministic way), OR — as a backstop — an
  IDENTICAL failure message on a same-inputs `BuildVRT` retry (classification-only,
  never reused even on success). Analogously, an OPEN-time failure that
  itself classifies `"unknown"` (round 3 assumed every open-time failure
  is directly classifiable; a trickling header GET aborted by curl's
  low-speed-abort gives "TIFFReadDirectory: Failed to read directory at
  offset N", which is not — #223 round 4 review, IMPORTANT R3-I2) is
  routed through the SAME cache-cleared per-key probe
  (`compute._reclassify_unknown_open_failure`) rather than defaulting to
  permanent. Note `strict=True`
  is a real trade-off, not "unaffected" (#223 round 3, M-A): one bad key in
  an otherwise-healthy multi-key set demotes/retries the WHOLE set, by
  design — there is no silent per-key partial acceptance path. A
  set/polygon that exhausts its in-place budget is DEFERRED, not
  immediately failed — after every other set in the batch and the `_recover`
  walk finish, `run_batch` pauses `compute._DEFERRED_PASS_PAUSE_S` (60 s) and
  gives every deferred item ONE more full attempt; only if THAT also fails
  transiently does `run_batch` FAIL THE WHOLE ARRAY TASK LOUDLY — raise,
  write NO `batch_XXXX.parquet` — rather than silently falling through to a
  lower-ranked candidate (#223 round 2, I4: the in-place budget can be
  shorter than the real outage — see below). `n_recovered` counts a
  candidate that only resolved on the deferred pass too (#223 round 3,
  I-B), and a `_recover` walk resumed on the deferred pass picks up
  immediately AFTER the candidate that deferred, never re-trying (and
  re-counting) an earlier one already known permanently bad, running in
  its OWN `ThreadPoolExecutor` pass AFTER the deferred pass's own executor
  has fully exited rather than nested inside it (#223 round 3, M-C; round
  4 review, M3 — nesting could reach 2x `n_threads` concurrent open
  handles for no benefit). A shared `threading.Event`
  lets a still-retrying sibling in the SAME pass bail out early once ANY
  set/polygon in that pass confirms the network is down, instead of every
  one independently burning its own in-place budget to the same conclusion
  (I3);
  it's reset before the deferred pass so that pass gets its own fair first
  attempt. The operator's remedy for a task that still fails is to resubmit
  that array index, AND its downstream stages, or resubmit the whole
  `submit_dprst_depth.sh` DAG (idempotent) — see
  `slurm_batch/HPC_REFERENCE.md`'s dprst_depth Recovery section.
  This closes TWO real incidents (2026-09-20, tjc smoke rerun, 8 tile tasks
  x 8 threads all starting within the same second). The first (job
  4529029): a cluster-wide DNS failure ("CURL error: Could not resolve
  host: prd-tnm.s3.amazonaws.com", 532 times across 5 nodes within the
  single second 21:08:10) was, pre-fix, indistinguishable from a genuine
  PERMANENT miss — `_attempt` immediately advanced the candidate walk, and
  `_recover` deliberately skips the already-tried primary set, so once DNS
  recovered a moment later every affected polygon resolved against a
  lower-ranked candidate with no error at all: 4,822 of 5,535 polygons
  (87%) were silently read from other than their correctly-ranked primary
  source, and 578 single-candidate polygons got no row whatsoever. The
  SECOND (job 4532393, discovered testing the round-1 fix): the outage
  itself measured ~30s (21:49:54-21:50:24) while the then-5-attempt/~20s
  in-place budget exhausted by 21:50:16 — 8s before the network actually
  recovered — wrongly declaring a set persistent moments before it would
  have succeeded; the deferred second pass exists for exactly this.
  `interior_coverage` is written per polygon (a truncated
  interior is COVERAGE LOSS, not fill corruption — richdem excludes interior
  nodata cells) but nothing downstream FILTERS on it yet — the donor filter
  that would exclude low-coverage polygons from the regional calibration is
  not built. `sources.tag_and_assign` (the shared entry point for both the
  planner and the builder) enforces a consuming-end floor on the staged
  `dem_1m_inventory`/`wesm_project_attrs` themselves — an empty or
  well-formed-but-partial inventory otherwise ships a complete all-10m
  product at exit code 0 with no other signal, exactly as a producer-side
  bug on this branch twice did during development (88,403 tiles/357 of 967
  projects, then 121,849/875 — the measured full CONUS inventory, 2026-09-20,
  is 125,627 tiles/939 projects; `wesm_project_attrs` measures 932 rows, a
  close but NOT identical count). Same doctrine as `min_onstream_comids`/
  `min_endorheic_comids`: default floors are module constants in `sources.py`
  (`DEFAULT_MIN_INVENTORY_TILES=100_000`/`DEFAULT_MIN_INVENTORY_PROJECTS=900`/
  `DEFAULT_MIN_PROJECT_ATTRS_ROWS=500`), overridable per fabric
  (`min_dem_1m_tiles`/`min_dem_1m_projects`/`min_wesm_project_attrs_rows`) but
  with no legitimate reason to lower them today, since every fabric profile
  points at the same shared, CONUS-wide staged file. The two inventory floors
  are NOT redundant against those two historical incidents: the tile floor
  catches only the first (88,403 < 100,000; 121,849 is not below it), while
  the project floor catches BOTH (357 and 875 are both < 900) — an earlier
  400/500-range project floor would have let the second incident (875
  projects) straight through, which is exactly what two independent review
  passes caught. **An `"unknown"` cause-chain verdict is NEVER, by itself,
  grounds to call a source permanent** (#223 round 5 review) — PERMANENT
  requires EITHER an explicit marker/status matched in the chain, OR a
  failure that reproduces while every key's header opens cleanly on a
  cache CLEARED first (`_clear_vsicurl_cache`, R3-C1's own precondition —
  a probe/reproduction against a STALE cached header can never tell
  "unknown" apart from "permanent" either way). Rounds 2-4 each found
  another call site where this slipped through; round 5's own finding
  (CRITICAL R4-C1) was `_probe_keys_for_real_cause`'s per-key loop itself:
  a failing key whose OWN chain classified `"unknown"` (a persistent
  low-speed brown-out — curl aborting a trickling header fetch mid-probe —
  surfaces as "TIFFReadDirectory: Failed to read directory at offset N",
  carrying no HTTP/curl text, indistinguishable in shape from the OPEN-time
  R3-I2 finding) was recorded as the representative PERMANENT cause, and
  BOTH `_reclassify_unknown_read_failure` and `_reclassify_unknown_open_
  failure` then called `_is_transient_error_chain(probed)` on it — `False`
  for `"unknown"` — silently promoting a brown-out that was STILL ONGOING
  to a confirmed-permanent verdict (reproduced directly, job-equivalent
  probe, 2026-09-21: a persistent brown-out demoted at BOTH read and open
  time). Fixed two ways, together: (1) the probe loop itself now returns a
  failing key's exception immediately whenever that key's OWN chain is
  NOT explicitly `"permanent"` (transient or unknown alike) — only a key
  that EVERY OTHER failing key also confirms explicitly permanent ever
  accumulates as the returned "permanent" cause; (2) both reclassify
  functions now read a non-`None` probe result via `not
  _is_permanent_error_chain(probed)`, not `_is_transient_error_chain
  (probed)` — the former is `True` for both `"transient"` and `"unknown"`,
  the latter wrongly `False` for `"unknown"` too. A SEPARATE, adjacent gap
  the same audit found (IMPORTANT R4-I1): `open_tile_set`'s BuildVRT
  backstop (R3-I1) used to set `real_cause = build_exc` directly when a
  same-inputs retry reproduced an IDENTICAL failure with every key
  probed healthy — but `build_exc` is a bare, unmarked message (e.g.
  "Can't open <url>."), so `_classify_error_chain` read the resulting
  `TileSetOpenError` as `"unknown"` too, and `_reclassify_unknown_open_
  failure`'s own per-key probe (finding every key healthy, for the SAME
  reason BuildVRT's backstop retry did) reclassified it TRANSIENT —
  retrying, deferring, and ultimately FAILING THE WHOLE ARRAY TASK forever
  over a condition a same-inputs retry had already PROVEN reproducible.
  Fixed by wrapping that case in a new exception carrying an explicit
  `"buildvrt failure reproduced on healthy keys"` marker (added to
  `_PERMANENT_ERROR_MARKERS`), with `build_exc` preserved one level down
  as `__cause__` for diagnostics. **The SAME audit also found this marker
  gap was not unique to the backstop case**: `_PERMANENT_BUILDVRT_MARKERS`
  ("gdalbuildvrt does not support", covering a genuinely heterogeneous
  projection/band-count/band-dtype mosaic) was ALREADY a real, distinct
  list from `_PERMANENT_ERROR_MARKERS` — `_build_exc_is_permanent` reads
  the former to decide `real_cause = build_exc` in `open_tile_set`, but
  nothing made `_classify_error_chain` (what every downstream caller
  actually reads) recognize that same text, so EVERY genuinely
  heterogeneous-mosaic tile set suffered the identical "unknown ->
  wrongly-transient" failure mode, not just the backstop-reproduced one —
  verified directly against a real `TileSetOpenError` built from a real
  heterogeneous-CRS `BuildVRT` failure (classified `"unknown"` before this
  fix). The two existing tests for that path
  (`test_open_tile_set_still_treats_a_genuinely_heterogeneous_projection_
  as_permanent`, and the band-count/dtype pair) only asserted
  `_is_transient_error_chain(...) is False` — ALSO true for `"unknown"` —
  which is exactly why this gap went unnoticed through three prior review
  rounds; they now also assert `_is_permanent_error_chain(...) is True`.
  Fixed by adding `"gdalbuildvrt does not support"` to `_PERMANENT_ERROR_
  MARKERS` too, so the two marker lists agree on every case
  `_build_exc_is_permanent` already recognized. **A full audit of every
  `_classify_error_chain`/`_is_transient_error_chain`/`_is_permanent_
  error_chain` call site in `compute.py`** (round 5's own mandate, since
  rounds 2-4 each found ANOTHER instance) confirmed no OTHER site has this
  flaw: `_retry_compute_one` and `_resolve_open_transient` both already
  delegate an `"unknown"` verdict to the (now-fixed) reclassify functions
  rather than defaulting it themselves; `_reclassify_unknown_read_
  failure`'s OWN fresh-reproduction except-block (the case where
  `_probe_keys_for_real_cause` found every key healthy in the FIRST
  place) correctly treats a REPRODUCED `"unknown"` on that fresh,
  cache-cleared connection as PERMANENT — that IS the doctrine's second
  legitimate path to permanence, not a bug. Also fixed in the same round
  (MINOR M-1): `_clear_vsicurl_cache` used to swallow every cache-clear
  failure silently; it now logs WARNING for a genuine `/vsicurl/http(s)://
  ...` key (the case R3-C1's whole fix depends on) and DEBUG for anything
  else (a bare `/vsicurl/foo.tif` with no real host, or a local path —
  verified directly that `gdal.VSICurlPartialClearCache` doesn't even
  raise for a well-formed real URL regardless of host reachability; only a
  `/vsicurl/`-prefixed key with NO scheme raises "Missing url parameter").
- **`sources.assign_sources`'s per-polygon loop is slow enough to size SLURM
  jobs around.** Measured against the real staged inventory: ~9.97-15 ms per
  1m-tagged polygon (`rank_candidates`'s per-polygon `gpd.GeoDataFrame(...)`
  construction is 55% of it), 0.43 ms per 10m polygon — 33-65 minutes at CONUS
  scale (286k-393k dprst polygons), paid once by the tiled pipeline's plan job
  (`slurm_batch/plan_dprst_depth_batches.batch`) and again by the build stage's
  re-tagging (`submit_dprst_depth.sh`'s stage-3 override) — both are sized to
  `--time=04:00:00` for this. The optimisation itself (hoisting the
  GeoDataFrame construction, or letting the builder tag without assigning) is
  a deliberate follow-up, not a fix folded into a time-budget correction.
- **CONUS-scale memory: stream/window, never hold a full-grid array.** The CONUS
  template is 153830×109901 ≈ 16.9 B cells — ~17 GB as uint8, ~68 GB as int32,
  ~135 GB as float64. Oregon (~0.56 B cells) hides this; CONUS OOMs any depstor
  builder that materializes a full-grid array (or a redundant copy of one).
  Follow `carea_map`'s windowed-strip pattern (`STRIP_ROWS`); reproject with
  streaming `gdal.Warp`, never in-memory `rioxarray.reproject_match` (it blew a
  17 GB uint8 FDR to ~400 GB and OOM-killed routing); use
  `astype(np.int32, copy=False)` so label arrays aren't duplicated. The
  remaining full-grid steps (`waterbody` clump, `dprst` regions) fit at
  `--mem=384G` but are the memory ceiling; `routing` is now per-VPU tiled with
  an in-process D8 kernel (~80 GB peak measured for CONUS — the whole-CONUS
  `vpu_id` + `drains` arrays plus the largest VPU window's working set; run at
  `--mem=96G`, not 64G), so it's no longer one of them.
- **`carea_max`/`smidx_coef` threshold mode.** The legacy `absolute` thresholds
  (8.0/15.6) are only calibrated against VPU 01's ArcPy TWI distribution. For
  any other fabric use `threshold_mode: percentile` in
  `configs/depstor/depstor_rasters.yml` with `twi_raster` pointing at
  `twi_hydrodem.vrt` and run the `twi_reference` shared-raster step first.
