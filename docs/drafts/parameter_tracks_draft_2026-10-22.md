# Proposed parameter taxonomy (draft for discussion)

123 rows = 116 HI-dictionary parameters + 7 pywatershed-only. Primary axis: lifecycle track. Secondary: pywatershed Process. Sources: pywatershed 2.0.4 (Process lists and PRMS-module metadata), TM 6-B9 app. 1, TM 6-B10 Table 1. The former T5 (dprst dynamics NHM v1 calibrated) is folded into T1/T4: this pipeline computes them, and TM 6-B10 does not re-calibrate them; the history survives as a note and the `nhm_v1_dprst_cal` CSV column.

| Track | n | What it means for tracking |
|---|---|---|
| T0 fabric-fixed | 16 | Born with the fabric gpkg. Version = fabric version. Never computed, never calibrated. |
| T1 computed-final | 30 | Computed from spatial/climate data, shipped as-is. NHM calibration never touches it. Version = source dataset + method. |
| T2 computed -> calibrated | 13 | Data-derived baseline that NHM calibration then adjusts (mostly 'Percent' = keeps the spatial pattern). Two versions to track: baseline, calibrated. |
| T3 default -> calibrated | 14 | Starts as one constant; calibration ('Range') makes it spatially varying. Baseline needs no computation; only the calibrated layer varies. |
| T4 default-fixed | 31 | Constant, never calibrated. One versioned constants table. |
| T5 initial-state | 7 | Spin-up outputs, not parameters. Track by simulation run / restart file. |
| T6 control | 9 | Units, print flags, gage wiring. Not a parameter in the pywatershed sense. |
| T7 runtime-derived | 3 | pywatershed computes it (hru_in_to_cf from hru_area; K_coef inside muskingum_mann). Do not store. |

## T0 fabric-fixed (16)

| parameter | dims | pywatershed Process | PRMS module(s) | origin | byHRU | byHW step | this pipeline | note |
|---|---|---|---|---|---|---|---|---|
| `hru_lon` | nhru | - | basin | fabric |  |  | fabric gpkg | not consumed by pywatershed |
| `hru_segment_nhm` | nhru | - | routing,streamflow,strmflow_in_out,muskingum | fabric |  |  | fabric gpkg | not consumed by pywatershed |
| `nhm_id` | nhru | - | basin,setup_param,nhru_summary | fabric |  |  | fabric gpkg | not consumed by pywatershed |
| `nhm_seg` | nsegment | - | basin,setup_param,nsegment_summary | fabric |  |  | fabric gpkg | not consumed by pywatershed |
| `poi_gage_id` | npoigages | - | basin,prms_summary | fabric |  |  | fabric gpkg | not consumed by pywatershed |
| `poi_gage_segment` | npoigages | - | basin,prms_summary | fabric |  |  | fabric gpkg | not consumed by pywatershed |
| `poi_type` | npoigages | - | basin | fabric |  |  | fabric gpkg | not consumed by pywatershed |
| `hru_area` | nhru | Atmosphere,Channel,Groundwater,Runoff,Soilzone,SolarGeometry | basin,convert_params | fabric |  |  | fabric gpkg |  |
| `hru_lat` | nhru | Atmosphere,SolarGeometry | basin | fabric |  |  | fabric gpkg |  |
| `hru_segment` | pws-only | Channel | routing,streamflow,strmflow_in_out,muskingum | fabric |  |  | fabric gpkg | missing from HI dictionary |
| `seg_length` | nsegment | Channel | strmflow,muskingum_mann,mizuroute,stream_temp | fabric |  |  | fabric gpkg |  |
| `segment_type` | nsegment | Channel | routing,streamflow,muskingum | fabric |  |  | fabric gpkg |  |
| `to_segment` | nsegment | Channel | routing,streamflow,strmflow_in_out,muskingum | fabric |  |  | fabric gpkg | pywatershed spells it `tosegment` |
| `tosegment` | pws-only | Channel | routing,streamflow,strmflow_in_out,muskingum | fabric |  |  | fabric gpkg | missing from HI dictionary |
| `tosegment_nhm` | pws-only | Channel | setup_param | fabric |  |  | fabric gpkg | inert: declared by PRMSChannel, never read (tosegment is what routes); missing from HI dictionary |
| `hru_type` | nhru | Runoff,Snow,Soilzone | basin | fabric |  |  | fabric gpkg |  |

## T1 computed-final (30)

| parameter | dims | pywatershed Process | PRMS module(s) | origin | byHRU | byHW step | this pipeline | note |
|---|---|---|---|---|---|---|---|---|
| `hru_elev` | nhru | - | basin | terrain |  |  | exported | not consumed by pywatershed |
| `dday_intcp` | nhru, nmonths | Atmosphere | ddsolrad | climate-solved |  |  | NOT PRODUCED |  |
| `dday_slope` | nhru, nmonths | Atmosphere | ddsolrad | climate-solved |  |  | NOT PRODUCED |  |
| `jh_coef_hru` | nhru | Atmosphere | potet_jh | climate-solved |  |  | NOT PRODUCED |  |
| `hru_aspect` | nhru | Atmosphere,SolarGeometry | basin | terrain |  |  | exported |  |
| `hru_slope` | nhru | Atmosphere,SolarGeometry | basin | terrain |  |  | exported |  |
| `snow_intcp` | nhru | Canopy | intcp | landcover |  |  | exported |  |
| `srain_intcp` | nhru | Canopy | intcp | landcover |  |  | exported |  |
| `wrain_intcp` | nhru | Canopy | intcp | landcover |  |  | exported |  |
| `covden_sum` | nhru | Canopy,Snow | basin | landcover |  |  | exported |  |
| `covden_win` | nhru | Canopy,Snow | basin | landcover |  |  | exported |  |
| `cov_type` | nhru | Canopy,Snow,Soilzone | basin | landcover |  |  | exported |  |
| `seg_depth` | nsegment | Channel | muskingum_mann | segment-hydraulics |  |  | NOT PRODUCED |  |
| `seg_slope` | nsegment | Channel | strmflow,muskingum_mann,mizuroute,stream_temp | terrain |  |  | NOT PRODUCED |  |
| `dprst_depth_avg` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | hydrography |  |  | exported | NHM v1 calibrated this per-HRU vs MWBM (TM 6-B9); TM 6-B10 does not |
| `dprst_flow_coef` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | geology |  |  | exported | NHM v1 calibrated this per-HRU vs MWBM (TM 6-B9); TM 6-B10 does not |
| `dprst_seep_rate_clos` | pws-only | Runoff | srunoff,srunoff_smidx,srunoff_carea | geology |  |  | NOT PRODUCED | NHM v1 calibrated this per-HRU vs MWBM (TM 6-B9); TM 6-B10 does not; TODO TM 6-B9: set equal to dprst_seep_rate_open (trivial copy, not yet exported); missing from HI dictionary |
| `dprst_seep_rate_close` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | geology |  |  | NOT PRODUCED | pywatershed spells it `dprst_seep_rate_clos`; NHM v1 calibrated this per-HRU vs MWBM (TM 6-B9); TM 6-B10 does not; TODO TM 6-B9: set equal to dprst_seep_rate_open (trivial copy, not yet exported) |
| `dprst_seep_rate_open` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | geology |  |  | exported | NHM v1 calibrated this per-HRU vs MWBM (TM 6-B9); TM 6-B10 does not |
| `op_flow_thres` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | hydrography |  |  | exported | NHM v1 calibrated this per-HRU vs MWBM (TM 6-B9); TM 6-B10 does not |
| `smidx_exp` | nhru | Runoff | srunoff,srunoff_smidx | climate-solved |  |  | NOT PRODUCED |  |
| `sro_to_dprst_imperv` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | hydrography |  |  | exported |  |
| `sro_to_dprst_perv` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | hydrography |  |  | exported |  |
| `dprst_frac` | nhru | Runoff,Soilzone | basin | hydrography |  |  | exported |  |
| `hru_percent_imperv` | nhru | Runoff,Soilzone | basin | landcover |  |  | exported |  |
| `hru_deplcrv` | nhru | Snow | snowcomp | climate-solved |  |  | exported |  |
| `snarea_thresh` | nhru | Snow | snowcomp | climate-solved |  |  | exported |  |
| `tstorm_mo` | nhru, nmonths | Snow | snowcomp | climate-solved |  |  | NOT PRODUCED |  |
| `slowcoef_lin` | nhru | Soilzone | soilzone | geology |  |  | exported |  |
| `soil_type` | nhru | Soilzone | soilzone | soils |  |  | exported |  |

## T2 computed -> calibrated (13)

| parameter | dims | pywatershed Process | PRMS module(s) | origin | byHRU | byHW step | this pipeline | note |
|---|---|---|---|---|---|---|---|---|
| `jh_coef` | nhru, nmonths | Atmosphere | potet_jh | climate-solved | Percent | Not used | NOT PRODUCED |  |
| `tmax_allrain_offset` | nhru, nmonths | Atmosphere | precip_1sta,precip_laps,precip_dist2,precipitation_hru,convert_params | climate-solved | Percent | 4 | NOT PRODUCED | calibrated only where snow |
| `tmax_allsnow` | nhru, nmonths | Atmosphere,Snow | precip_1sta,precip_laps,precip_dist2,precipitation_hru,convert_params | climate-solved | Percent | 4 | NOT PRODUCED | calibrated only where snow |
| `gwflow_coef` | nhru | Groundwater | gwflow | geology | Percent | 3 | exported |  |
| `carea_max` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | terrain | Percent | 4 | exported |  |
| `smidx_coef` | nhru | Runoff | srunoff,srunoff_smidx | terrain | Not used | 4 | exported |  |
| `soil_moist_max` | nhru | Runoff,Soilzone | soilzone,convert_params | soils | Percent | 3 | exported |  |
| `rad_trncf` | nhru | Snow | snowcomp | landcover | Percent | 4 | exported | calibrated only where snow |
| `snarea_curve` | ndeplval | Snow | snowcomp | climate-solved | Range | Not used | exported |  |
| `fastcoef_lin` | nhru | Soilzone | soilzone | geology | Percent | 3 | exported |  |
| `soil2gw_max` | nhru | Soilzone | soilzone | geology | Percent | 2 | exported |  |
| `soil_rechr_max_frac` | nhru | Soilzone | soilzone,convert_params | soils | Percent | 1 | NOT PRODUCED |  |
| `ssr2gw_rate` | nhru | Soilzone | soilzone | geology | Not used | 4 | exported |  |

## T3 default -> calibrated (14)

| parameter | dims | pywatershed Process | PRMS module(s) | origin | byHRU | byHW step | this pipeline | note |
|---|---|---|---|---|---|---|---|---|
| `adjmix_rain` | nhru, nmonths | Atmosphere | precip_1sta,precip_laps,precip_dist2,precipitation_hru | default-constant | Not used | 4 | constant table | calibrated only where snow |
| `radmax` | nhru, nmonths | Atmosphere | ccsolrad,ddsolrad,solar_radiation_hru | default-constant | Range | 3 | constant table |  |
| `rain_cbh_adj` | nhru, nmonths | Atmosphere | precipitation_hru | default-constant | Range | 1 | constant table |  |
| `snow_cbh_adj` | nhru, nmonths | Atmosphere | precipitation_hru | default-constant | Range | 1 | constant table | calibrated only where snow |
| `tmax_cbh_adj` | nhru, nmonths | Atmosphere | temperature_hru | default-constant | Range | 4 | constant table |  |
| `tmin_cbh_adj` | nhru, nmonths | Atmosphere | temperature_hru | default-constant | Range | 4 | constant table |  |
| `potet_sublim` | nhru | Canopy,Snow | snowcomp | default-constant | Not used | 4 | constant table | calibrated only where snow |
| `mann_n` | nsegment | Channel | muskingum_mann,mizuroute | default-constant | Not used | 4 | constant table |  |
| `snowinfil_max` | nhru | Runoff | srunoff,srunoff_area,srunoff_smidx | default-constant | Not used | 4 | constant table | calibrated only where snow |
| `cecn_coef` | nhru, nmonths | Snow | snowcomp | default-constant | Not used | 3 | constant table |  |
| `emis_noppt` | nhru | Snow | snowcomp | default-constant | Not used | 4 | constant table | calibrated only where snow |
| `freeh2o_cap` | nhru | Snow | snowcomp | default-constant | Range | 4 | constant table |  |
| `slowcoef_sq` | nhru | Soilzone | soilzone | default-constant | Range | 2 | constant table |  |
| `ssr2gw_exp` | nhru | Soilzone | soilzone | default-constant | Not used | 4 | constant table |  |

## T4 default-fixed (31)

| parameter | dims | pywatershed Process | PRMS module(s) | origin | byHRU | byHW step | this pipeline | note |
|---|---|---|---|---|---|---|---|---|
| `epan_coef` | nhru, nmonths | - | intcp | default-constant |  |  | constant table | not consumed by pywatershed |
| `ppt_rad_adj` | nhru, nmonths | Atmosphere | ccsolrad,ddsolrad,solar_radiation_hru | default-constant |  |  | constant table |  |
| `radadj_intcp` | nhru, nmonths | Atmosphere | ddsolrad | default-constant |  |  | constant table |  |
| `radadj_slope` | nhru, nmonths | Atmosphere | ddsolrad | default-constant |  |  | constant table |  |
| `tmax_index` | nhru, nmonths | Atmosphere | ddsolrad | default-constant |  |  | constant table |  |
| `transp_beg` | nhru | Atmosphere | transp_tindex | default-constant |  |  | constant table |  |
| `transp_end` | nhru | Atmosphere | transp_tindex | default-constant |  |  | constant table |  |
| `transp_tmax` | nhru | Atmosphere | transp_tindex | default-constant |  |  | constant table |  |
| `radj_sppt` | nhru | Atmosphere,SolarGeometry | ccsolrad,ddsolrad,solar_radiation_hru | default-constant |  |  | constant table |  |
| `radj_wppt` | nhru | Atmosphere,SolarGeometry | ccsolrad,ddsolrad,solar_radiation_hru | default-constant |  |  | constant table |  |
| `x_coef` | nsegment | Channel | routing,streamflow,muskingum,muksingum_mann | default-constant |  |  | constant table |  |
| `gwsink_coef` | nhru | Groundwater | gwflow | default-constant |  |  | constant table |  |
| `gwstor_min` | nhru | Groundwater | gwflow | default-constant |  |  | constant table | inert: declared by PRMSGroundwater, never read |
| `dprst_et_coef` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | default-constant |  |  | constant table | NHM v1 calibrated this per-HRU vs MWBM (TM 6-B9); TM 6-B10 does not; TODO investigate: ET adjustment on depression water surface; no data baseline yet |
| `dprst_frac_open` | nhru | Runoff | basin | default-constant |  |  | constant table |  |
| `imperv_stor_max` | nhru | Runoff | srunoff,srunoff_area,srunoff_smidx | default-constant |  |  | constant table |  |
| `va_clos_exp` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | default-constant |  |  | constant table |  |
| `va_open_exp` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | default-constant |  |  | constant table |  |
| `albset_rna` | one | Snow | snowcomp | default-constant |  |  | constant table |  |
| `albset_rnm` | one | Snow | snowcomp | default-constant |  |  | constant table |  |
| `albset_sna` | one | Snow | snowcomp | default-constant |  |  | constant table |  |
| `albset_snm` | one | Snow | snowcomp | default-constant |  |  | constant table |  |
| `den_init` | one | Snow | snowcomp | default-constant |  |  | constant table |  |
| `den_max` | one | Snow | snowcomp | default-constant |  |  | constant table |  |
| `melt_force` | nhru | Snow | snowcomp | default-constant |  |  | constant table |  |
| `melt_look` | nhru | Snow | snowcomp | default-constant |  |  | constant table |  |
| `settle_const` | one | Snow | snowcomp | default-constant |  |  | constant table |  |
| `fastcoef_sq` | nhru | Soilzone | soilzone | default-constant |  |  | constant table |  |
| `pref_flow_den` | nhru | Soilzone | soilzone | default-constant |  |  | constant table |  |
| `pref_flow_infil_frac` | pws-only | Soilzone | soilzone | default-constant |  |  | constant table | missing from HI dictionary |
| `sat_threshold` | nhru | Soilzone | soilzone,convert_params | default-constant |  |  | constant table |  |

## T5 initial-state (7)

| parameter | dims | pywatershed Process | PRMS module(s) | origin | byHRU | byHW step | this pipeline | note |
|---|---|---|---|---|---|---|---|---|
| `segment_flow_init` | nsegment | Channel | muskingum,muskingum_lake,muskingum_mann | spinup-state |  |  | spin-up run |  |
| `gwstor_init` | nhru | Groundwater | gwflow | spinup-state |  |  | spin-up run |  |
| `dprst_frac_init` | nhru | Runoff | srunoff,srunoff_smidx,srunoff_carea | spinup-state |  |  | spin-up run |  |
| `snowpack_init` | nhru | Snow | snowcomp | spinup-state |  |  | spin-up run |  |
| `soil_moist_init_frac` | nhru | Soilzone | soilzone,convert_params | spinup-state |  |  | spin-up run |  |
| `soil_rechr_init_frac` | nhru | Soilzone | soilzone,convert_params | spinup-state |  |  | spin-up run |  |
| `ssstor_init_frac` | nhru | Soilzone | soilzone,convert_params | spinup-state |  |  | spin-up run |  |

## T6 control (9)

| parameter | dims | pywatershed Process | PRMS module(s) | origin | byHRU | byHW step | this pipeline | note |
|---|---|---|---|---|---|---|---|---|
| `elev_units` | one | - | basin | control |  |  | constant table | not consumed by pywatershed |
| `outlet_sta` | one | - | basin_sum | control |  |  | constant table | not consumed by pywatershed |
| `precip_units` | one | - | precip_1sta,precip_laps,precip_dist2,precipitation_hru | control |  |  | constant table | not consumed by pywatershed |
| `print_freq` | one | - | basin_sum | control |  |  | constant table | not consumed by pywatershed |
| `print_type` | one | - | basin_sum | control |  |  | constant table | not consumed by pywatershed |
| `runoff_units` | one | - | obs | control |  |  | constant table | not consumed by pywatershed |
| `temp_units` | one | Atmosphere | temp_1sta,temp_laps,temp_dist2,temperature_hru | control |  |  | constant table |  |
| `obsin_segment` | nsegment | Channel | routing,streamflow,muskingum | control |  |  | constant table | inert: declared; `todo` in PRMSChannel, flow replacement not implemented |
| `obsout_segment` | nsegment | Channel | routing,streamflow,muskingum | control |  |  | constant table | inert: declared; `todo` in PRMSChannel, flow replacement not implemented |

## T7 runtime-derived (3)

| parameter | dims | pywatershed Process | PRMS module(s) | origin | byHRU | byHW step | this pipeline | note |
|---|---|---|---|---|---|---|---|---|
| `K_coef` | nsegment | - | routing,streamflow,muskingum,muskingum_mann | runtime-derived |  |  | pywatershed computes | not consumed by pywatershed |
| `doy` | pws-only | Atmosphere,Snow,SolarGeometry | - | runtime-derived |  |  | pywatershed computes | missing from HI dictionary |
| `hru_in_to_cf` | pws-only | Groundwater,Runoff,Soilzone | - | runtime-derived |  |  | pywatershed computes | missing from HI dictionary |
