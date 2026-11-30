# White paper outline — Estimating surface-depression storage depth (`dprst_depth_avg`) from 3DEP topography

**Status:** outline for review (2026-09-23). Target format: a Quarto document
(`dprst_depth.qmd`) with executable Python cells. Part A uses synthetic examples that
call the production functions directly. Part B uses real results from a CONUS fabric.

**Audience:** USGS NHM/PRMS colleagues (hydrologists and modelers). They know
PRMS depression storage, but they do not know this codebase. Code is shown where it
explains the method; operational detail (SLURM, retries, tile inventory mechanics)
goes in an appendix or is left out.

**Working title options**
1. *Measuring depression-storage depth for the National Hydrologic Model from 3DEP lidar*
2. *From calibrated constant to measured parameter: `dprst_depth_avg` for PRMS/NHM*

---

## 1. Summary (1 page)

- What `dprst_depth_avg` is: the mean depth (volume / area) of surface-depression
  storage in an HRU, in inches.
- Previous practice: a constant code default (132 in), then per-HRU calibration in
  NHM v1.0 (range 10–300 in, median 49 in; Driscoll et al. 2020).
- What we do instead: measure each depression's volume/area from best-available 3DEP
  topography, and fill the polygons that the DEM cannot see (hydro-flattened water
  surfaces) from measured neighbours in the same ecoregion.
- Headline numbers (to re-measure on the chosen fabric): share of polygons measured
  vs filled, achieved 1 m vs 10 m resolution, and the median dprst-bearing HRU depth
  compared with NHM's calibrated median.
- Consequence: `op_flow_thres = 1.0` is defensible, because storage capacity is now
  measured rather than calibrated.

## 2. Background and motivation

2.1 **Depression storage in PRMS.** The `dprst` reservoir, its parameters, and how
`dprst_depth_avg` sets the maximum storage volume together with `dprst_frac`
(Markstrom et al. 2015; Regan et al. 2018). A small schematic of the depression
reservoir, with the flow and spill paths.

2.2 **How NHM v1.0 got its values.** Five dprst parameters were calibrated per HRU,
using Monthly Water Balance Model runoff as a storage proxy (Driscoll et al. 2020;
Hay et al. 2018; Bock et al. 2016). The distributions are published. The code default
(132 in) is 2.7× the calibrated median.

2.3 **Why measure it now.**
- 3DEP 1 m lidar now covers most of CONUS dprst area (Sugarbaker et al. 2014;
  Arundel et al. 2015).
- Calibrated capacity absorbs other model errors, and it cannot be transferred to a
  new fabric.
- Measurement is reproducible for any fabric: gfv2, gfv2r2, regional fabrics.

2.4 **Which waterbodies count as depression storage.** A short summary with a pointer
elsewhere, not a full treatment. The dprst polygon set comes from NHDPlus waterbodies
minus the on-stream set (segment-driven classifier), plus endorheic demotion and
forced Playa (McKay et al. 2012). This paper takes that set as given.

## 3. The core idea: depth-to-spill from a DEM

3.1 **Depression filling.** Filled DEM − raw DEM gives the depth to the spill
elevation. Priority-flood filling (Wang & Liu 2006; Barnes et al. 2014) is done with
RichDEM (Barnes 2016), in float64.

3.2 **From a depth field to a parameter.** Within each polygon interior,
V = Σ depth·a and A = Σ a, and mean depth = V/A. Explain why the parameter is a
mean, not a maximum.

3.3 **Why a raw DEM, not the NHDPlus HydroDEM.** `fdr.vrt`/HydroDEM is already filled,
so filled − raw ≡ 0 on it.

> **Synthetic example 1 — a bowl with a spill point.** Build an analytic DEM (a
> paraboloid basin in a tilted plane, with a notch in the rim). Run
> `topo.depth_to_spill` on it. Show:
> (a) the raw DEM, (b) the filled DEM, (c) the depth field,
> (d) the analytic volume versus the computed volume, and
> (e) mean/max = 1/2 for a paraboloid, 1/3 for a cone.
> This validates the code against a closed-form answer.

> **Synthetic example 2 — resolution.** Resample the same bowl to 10 m and 30 m, and
> show how V/A degrades for small or shallow depressions. This motivates the ranking
> 1 m > 10 m.

## 4. The complication: hydro-flattening

4.1 **What the Lidar Base Specification does.** Water bodies of about 2 acres or more
are breakline-enforced to a constant elevation (Heidemann 2018). The DEM therefore
records the water surface, not the bed.

4.2 **What depth-to-spill sees over a flattened lake.** It sees only the freeboard
(spill − water surface). The submerged volume is invisible. Over outlet-controlled
ponds the freeboard is about 0.

4.3 **Detecting flatness.** An interior elevation range < 0.01 m. A flattened surface
is exactly constant, not merely low in variance.

4.4 **How much is flattened.** Phase-0 spike (ND Prairie Pothole Region):
SwampMarsh 21.7%, LakePond 11.0%, Reservoir 5.4%; Playa is dry, so the DEM is the bed.
Caveat: this is a single-region sample measured with the pre-#223 reader. Re-measure
it CONUS-wide from the provenance parquet (see 7.3).

> **Synthetic example 3 — flatten the bowl.** Fill the example-1 basin with water to
> a level below the spill, then set that surface to a constant. Show that measured
> depth falls to the freeboard only, and that the flatness detector fires.

## 5. Filling what the DEM cannot see

5.1 **Terrain-slope bathymetry (Hollister et al. 2011).** Max depth = mean shoreline
slope × the maximum distance to shore (`lakemorpho`; Hollister & Stachelek 2017;
also Hollister & Milstead 2010). Related work on predicting lake depth from
surrounding topography: Heathcote et al. 2015; Sobek 2011; Oliver et al. 2016;
Messager et al. 2016 (HydroLAKES).

5.2 **Max → mean.** Shape factors: cone 1/3, paraboloid 1/2 (Håkanson 1981;
Hayashi & van der Kamp 2000). The empirical mean/max median on ND donors is 0.53.

5.3 **Local validation.** On non-flat donors, raw Hollister gives R² = 0.17 with a
+3.2 m bias, and end-to-end R² = 0.06. That is too weak to use raw. The depth–area
regression gives R² ≈ 0 and was rejected.

5.4 **The regional fill actually used.** For each (EPA Level III ecoregion, FTYPE)
group (Omernik & Griffith 2014), compare two predictors by paired K-fold
cross-validation:
- the median measured donor depth, and
- a calibrated Hollister model (mean = ⅓ · k · max, fitted through the origin).

The calibrated model is used only where it wins on CV RMSE. Otherwise the fill
falls back through a ladder: ecoregion-only median → FTYPE-only median → 49 in floor.

5.5 **Physical cap.** Depths are capped at 300 in, the NHM calibrated maximum. This
addresses the valley/reservoir pour-point artifact seen in Oregon validation (a
352 ft outlier).

> **Synthetic example 4 — Hollister on analytic lakes.** Build a cone lake in
> terrain of known slope, apply `topo.lake_max_depth`, and show where it is exact and
> where it breaks: asymmetric shores, and a lake in a flat plain.

> **Synthetic example 5 — the CV contest.** Generate synthetic donor groups. In one,
> depth is truly slope-driven; in another it is noise. Run
> `fill.fit_ecoregion_models` and show that the median wins where it should, the
> calibrated Hollister wins where it should, and small groups skip the CV entirely.

## 6. From polygons to HRUs

6.1 **Burning to raster.** Each dprst cell carries its polygon's V/A. The raster is
masked to land_mask ∩ dprst_binary.

6.2 **Per-HRU mean.** The area-weighted mean over an HRU's dprst cells equals ΣV/ΣA
across the HRU's depressions, computed with exactextract (Baston). Converted from
metres to inches. An HRU with no dprst cells gets the 49 in floor.

6.3 **Provenance.** Each HRU carries its area-weighted majority `method`.

> **Synthetic example 6 — two depressions, one HRU.** Show that the burned-raster
> mean equals ΣV/ΣA, and that it differs from a naive mean of the polygon depths.

## 7. Results for a CONUS fabric (gfv2r2 or gfv2 — see open decision 1)

7.1 **Coverage and source resolution.** Achieved 1 m vs 10 m, by polygon count and
by area, mapped by ecoregion. Explain why tagged coverage (98.7%) overstated achieved
coverage (about 59%): hull footprints, then the real tile inventory.

7.2 **Method mix.** Measured / measured_capped / regional_fill /
calibrated_hollister / constant_floor, by polygon, by area, and by FTYPE.

7.3 **Flattened fraction CONUS-wide.** Tests whether the ND spike rates generalise.
This is a new measurement.

7.4 **Parameter distribution.** A CONUS map of `dprst_depth_avg`. A histogram
compared with the NHM v1.0 calibrated distribution (Driscoll et al. 2020), and with
the NhmParamDb values where HRUs map across.

7.5 **Case studies** (with 1 m DEM + polygon + depth-field panels):
- Prairie Pothole Region, ND: dense, shallow, mostly measured.
- An arid-West playa or endorheic basin (Great Basin / Great Salt Lake area).
- A humid-region hydro-flattened lake that gets a regional or Hollister fill.
- A reservoir or valley polygon that hits the 300 in cap.
- A 10 m-only polygon beside a 1 m one, to show the resolution effect.

7.6 **Hollister calibration results.** Which ecoregions chose calibrated Hollister,
their fitted k, and their CV skill.

## 8. Discussion

- **Measured median well below NHM's calibrated 49 in.** Candidate explanations:
  - the calibration absorbed other processes;
  - freeboard-only depths over outlet-controlled water;
  - 10 m smoothing.

  Which of these can we distinguish?
- **What `op_flow_thres = 1.0` means** when capacity is measured.
- **Limitations:**
  - the donor bias: non-flat donors are systematically the smaller or drier
    depressions;
  - `interior_coverage` is recorded but not yet used as a donor filter;
  - the inventory is a snapshot;
  - S1M was deferred;
  - the ND-only spike.
- **Implications for calibration:** fewer free parameters, or tighter bounds.

## 9. Conclusions and next steps

## Appendices

- **A. Reproducibility.** Repo commit, fabric, data-root paths, and how to rebuild the
  figures. The render needs the data root, so it runs on HPC.
- **B. Implementation notes for maintainers.** Tiled SLURM execution, the real tile
  inventory, best-source ranking, `read_padded` / window registration (#223), and
  transient-failure handling. Keep this short and link to
  `docs/dprst_depth_avg_reference.md`.
- **C. Parameter table.** Every column in `dprst_depth_polygons.parquet` and the
  merged CSV.

---

## References (draft — verify every entry before circulating)

Entries marked ✔ are already cited in this repo's docs. Entries marked ⚠ are from
memory; check author lists, pages and DOIs.

**PRMS / NHM**
- ✔ Markstrom, S.L., Regan, R.S., Hay, L.E., Viger, R.J., Webb, R.M.T., Payn, R.A., and LaFontaine, J.H., 2015, PRMS-IV, the Precipitation-Runoff Modeling System, version 4: USGS Techniques and Methods 6-B7, https://doi.org/10.3133/tm6B7.
- ✔ Regan, R.S., Markstrom, S.L., Hay, L.E., Viger, R.J., Norton, P.A., Driscoll, J.M., and LaFontaine, J.H., 2018, Description of the National Hydrologic Model for use with the Precipitation-Runoff Modeling System (PRMS): USGS Techniques and Methods 6-B9, https://doi.org/10.3133/tm6B9.
- ✔ Driscoll, J.M., Hay, L.E., Vanderhoof, M.K., and Viger, R.J., 2020, Spatiotemporal variability of modeled watershed scale surface-depression storage and runoff for the conterminous United States: JAWRA 56(1):16–29, https://doi.org/10.1111/1752-1688.12826.
- ✔⚠ Hay, L.E., Norton, P.A., Viger, R.J., Markstrom, S.L., Regan, R.S., and Vanderhoof, M.K., 2018, *Hydrological Processes* 32(4), https://doi.org/10.1002/hyp.11416. (The title is recorded inconsistently. I recall "Modelling surface-water depression storage in a Prairie Pothole Region"; `docs/Surface_depression_storage_Driscoll_2020.md` gives a different one.)
- ✔ Viger, R.J., Hay, L.E., Jones, J.W., and Buell, G.R., 2010, Effects of including surface depressions in the application of the Precipitation-Runoff Modeling System in the Upper Flint River Basin, Georgia: USGS SIR 2010-5062.
- ✔ Viger, R.J., and Leavesley, G.H., 2007, The GIS Weasel user's manual: USGS Techniques and Methods 6-B4.
- ✔ Bock, A.R., Hay, L.E., McCabe, G.J., Markstrom, S.L., and Atkinson, R.D., 2016, Parameter regionalization of a monthly water balance model for the conterminous United States: HESS 20:2861–2876.
- ⚠ pywatershed software citation (McCreight et al., USGS software release; confirm the current DOI).

**Elevation data and hydro-flattening**
- ⚠ Heidemann, H.K., 2018, Lidar base specification (ver. 1.3): USGS Techniques and Methods 11-B4, https://doi.org/10.3133/tm11B4. (Cite the version in force for the projects used; later 2.x revisions exist.)
- ⚠ Sugarbaker, L.J., et al., 2014, The 3D Elevation Program initiative—A call for action: USGS Circular 1399.
- ⚠ Arundel, S.T., et al., 2015, Preparing The National Map for the 3D Elevation Program—products, process and research: Cartography and Geographic Information Science 42(sup1):40–53.
- ⚠ USGS, 3DEP Work Unit Extent Spatial Metadata (WESM) and the 1 m / 1/3 arc-second staged products (web data citation, with access date).
- ⚠ McKay, L., et al., 2012, NHDPlus Version 2: User Guide (EPA/Horizon Systems).

**Depression filling / DEM processing**
- ⚠ Wang, L., and Liu, H., 2006, An efficient method for identifying and filling surface depressions in digital elevation models for hydrologic analysis and modelling: IJGIS 20(2):193–213.
- ⚠ Barnes, R., Lehman, C., and Mulla, D., 2014, Priority-flood: An optimal depression-filling and watershed-labeling algorithm for digital elevation models: Computers & Geosciences 62:117–127.
- ⚠ Barnes, R., 2016, RichDEM: Terrain analysis software (software citation).
- ⚠ Lindsay, J.B., 2016, Efficient hybrid breaching-filling sink removal methods for flow path enforcement in digital elevation models: Hydrological Processes 30:846–857. (Relevant to the #147 breach-vs-fill A/B, if it is discussed.)
- ⚠ Wu, Q., and Lane, C.R., 2017, Delineating wetland catchments and modeling hydrologic connectivity using lidar data and aerial imagery: HESS 21:3579–3595. (Lidar depression mapping, a close analogue.)

**Lake depth from surrounding topography / morphometry**
- ✔ Hollister, J.W., Milstead, W.B., and Urrutia, M.A., 2011, Predicting maximum lake depth from surrounding topography: PLoS ONE 6(9):e25764.
- ✔⚠ Hollister, J.W., and Milstead, W.B., 2010, Using GIS to estimate lake volume from limited data: Lake and Reservoir Management 26(3):194–199.
- ✔ Hollister, J.W., and Stachelek, J., 2017, lakemorpho: Calculating lake morphometry metrics in R: F1000Research 6:1718.
- ⚠ Heathcote, A.J., del Giorgio, P.A., and Prairie, Y.T., 2015, Predicting bathymetric features of lakes from the topography of their surrounding landscape: Canadian Journal of Fisheries and Aquatic Sciences 72:643–650.
- ⚠ Sobek, S., 2011, Predicting the depth and volume of lakes from map-derived parameters: Inland Waters 1:177–184.
- ⚠ Oliver, S.K., et al., 2016, Prediction of lake depth across a 17-state region in the United States: Inland Waters 6:314–324.
- ⚠ Messager, M.L., Lehner, B., Grill, G., Nedeva, I., and Schmitt, O., 2016, Estimating the volume and age of water stored in global lakes using a geo-statistical approach: Nature Communications 7:13603.
- ⚠ Håkanson, L., 1981, A Manual of Lake Morphometry: Springer. (Volume development and shape factors.)
- ⚠ Hayashi, M., and van der Kamp, G., 2000, Simple equations to represent the volume–area–depth relations of shallow wetlands in small topographic depressions: Journal of Hydrology 237:74–85. (The best physical basis for the max→mean shape factor in prairie potholes.)
- ⚠ "Martinsen and others 2023" is cited in `docs/dprst_depth_spike.md` without a full reference. Find it or drop it.

**Regionalisation and aggregation**
- ⚠ Omernik, J.M., and Griffith, G.E., 2014, Ecoregions of the conterminous United States: evolution of a hierarchical spatial framework: Environmental Management 54:1249–1266.
- ⚠ Baston, D., exactextract (software citation, GitHub/Zenodo).

**Internal sources to mine (not cited in the paper, but the evidence base)**
- `docs/dprst_depth_spike.md` — Phase-0 evidence (flattening rates, Hollister validation, regression rejection)
- `docs/dprst_depth_oregon_validation.md` — outlier cap, read-failure routing
- `docs/dprst_depth_avg_reference.md` — the method ladder and outputs, as the code does them
- `docs/superpowers/specs/2026-07-1{0,1}-dprst-depth-*.md` — design rationale
- `src/gfv2_params/dprst_depth/{topo,fill,aggregate,burn}.py` — the functions the synthetic examples call

---

## Decisions (2026-09-23)

1. **Part B uses gfv2r2**, the only CONUS product built on the current method.
2. **Quarto** is in a new `paper` pixi environment with its own solve group; see
   `../README.md`.
3. **Render on HPC under `srun`**, with results frozen under `_freeze/`.
4. **Part 1 is written** (`dprst_depth.qmd`): the technique, where it works, and each
   failure mode with its fallback. Still to write: aggregation to HRUs (§6), CONUS results
   and the comparison with the NHM calibrated values (§7), and the discussion.
5. **New finding while writing part 1: the flatness test misses many flattened lakes.** An
   NHD outline that takes in a few bank cells defeats the 1 cm range test, so the pipeline
   ships freeboard labelled as `measured`. In a sample of 150 measured 1 m LakePonds, 31%
   (95% interval 24–38%) had more than 80% of their interior at one elevation. This needs a
   decision and possibly an issue; see §5.3 of the paper.
