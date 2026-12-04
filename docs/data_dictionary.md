# Data dictionary: expected input files

Input files are written by `cohort_extraction/02_build_analytic_files.py` and placed in `apls_prim_sens_analysis/input_data/raw_data/`. Each file is one row per patient for one follow-up horizon, with or without baseline laboratory values:

`df_1y_df.csv`, `df_1y_labs.csv`, `df_2y_df.csv`, `df_2y_labs.csv`, `df_3y_df.csv`, `df_3y_labs.csv`, `df_4y_df.csv`, `df_4y_labs.csv`, `df_5y_df.csv`, `df_5y_labs_df.csv`

| Column | Description |
| --- | --- |
| `personid` | De-identified patient identifier (dropped before modeling) |
| `apls_first_date` | Date of first recorded APS diagnosis (ICD-10-CM D68.61) |
| `index_date`, `first_anticoag_date` | Date of first qualifying warfarin or DOAC record after diagnosis (time zero) |
| `death_date` | Recorded death date, if any |
| `censor_date` | End of horizon-specific follow-up |
| `event_flag` | 1 if death recorded within the horizon |
| `time_to_event_days` | Days from index to death or end of horizon |
| `age_at_index` | Age in years at index (median-imputed if missing, before adult restriction) |
| `gender`, `races`, `ethnicities` | Recorded sex, race and ethnicity |
| `treatment_group`, `treatment_binary` | Initial anticoagulant class (1 = DOAC, 0 = warfarin) |
| `htn` … `anemia` | Coded comorbidity indicators from diagnoses in the 365 days up to and including index, matched by ICD-10 prefix (see manuscript S2 Table) |
| `comorb_count` | Number of comorbidities (descriptive only) |
| `death_before_index_flag` | 1 if recorded death on or before index (excluded) |
| `acl_pos`, `b2gpi_pos`, `la_pos`, `triple_positive` | Antibody indicators from results in the 90 days up to and including index: 1 if the test name matched and the interpretation read positive/reactive/high or any numeric value > 0 was recorded (untested coded 0). `acl_pos` and `triple_positive` are 0 for all patients (see README) |
| `inr_value`, `inr_date` | Baseline **prothrombin time in seconds** (LOINC 5902-2; the column name is historical), most recent value in the 90-day window (laboratory files only) |
| `platelet_value`, `platelet_date` | Baseline platelet count, LOINC 26515-7 only (not used; about 97% missing) |
| `creatinine_value`, `creatinine_date` | Baseline serum creatinine (LOINC 2160-0), most recent value in the 90-day window (laboratory files only) |
