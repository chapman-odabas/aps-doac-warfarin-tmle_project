# Exported from Jupyter notebook "data_extraction_clean_v2" (Oracle Health Real-World Data environment, PySpark).
# Code only: cell outputs removed; spot-check lookups of individual patient IDs removed.

from pyspark.sql import SparkSession

conf = SparkConf() \
    .set("spark.executor.instances", "16") \
    .set("spark.executor.cores", "5") \
    .set("spark.executor.memory", "30g")\
    .set("spark.driver.memory", "30g")\
    .set("spark.driver.maxResultSize", "30g")

spark = SparkSession.builder.config(conf=conf).getOrCreate()


import pandas as pd
import re
from pyspark.sql import functions as F, Window
from pyspark.sql.functions import col, lower, desc, countDistinct, broadcast, split, explode, posexplode, element_at, size, lower
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, FloatType, IntegerType

# Set a style for the plots
spark.conf.set("spark.sql.broadcastTimeout", 60000)


spark.catalog.setCurrentDatabase("real_world_data_ed_aug_2025")
spark.sql("use real_world_data_ed_aug_2025")


COHORT_ICD10 = "D68.61"
FOLLOWUP_DAYS = 365
LAB_BASELINE_DAYS = 90
LOOKBACK_DAYS = 365

WARFARIN_LIST = ["warfarin", "coumadin", "jantoven"]
DOAC_LIST = ["apixaban", "rivaroxaban", "dabigatran", "edoxaban"]



person = (
    spark.table("real_world_data_ed_aug_2025.demographics")
    .select("personid", "yearofbirth", "gender", "races", "ethnicities")
    .dropDuplicates(["personid"])
    .withColumn("birth_date", F.to_date(F.concat(F.col("yearofbirth"), F.lit("-01-01"))))
)



death = (
    spark.table("real_world_data_ed_aug_2025.demographics")
    .select("personid", F.col("dateofdeath").alias("death_date_raw"))
    .dropDuplicates(["personid"])
    .withColumn("death_date", F.to_date(F.to_timestamp("death_date_raw")))
    .select("personid", "death_date")
)



diagnosis = (
    spark.table("real_world_data_ed_aug_2025.condition")
    .select(
        "personid",
        "encounterid",
        F.col("conditioncode.standard.id").alias("icd_code"),
        F.col("effectivedate").alias("diagnosis_date_raw"),
    )
    .withColumn("dx_ts", F.to_timestamp("diagnosis_date_raw"))
    .withColumn("dx_date", F.to_date("dx_ts"))
)


encounter = (
    spark.table("real_world_data_ed_aug_2025.encounter")
    .select(
        "encounterid", "personid",
        F.to_date(F.to_timestamp(F.col("actualarrivaldate"))).alias("admission_date"),
    )
)


meds = (
    spark.table("real_world_data_ed_aug_2025.medication")
    .select(
        "personid",
        "encounterid",
        F.col("drugcode.standard.primaryDisplay").alias("drug_name"),
        F.col("startdate").alias("order_date_raw"),
    )
    .withColumn("order_date", F.to_date(F.to_timestamp("order_date_raw")))
    .withColumn("drug_name_lc", F.lower(F.coalesce(F.col("drug_name"), F.lit(""))))
)



labs = (
    spark.table("real_world_data_ed_aug_2025.lab")
    .select(
        "personid",
        F.col("labcode.standard.primaryDisplay").alias("test_name"),
        F.col("labcode.standard.id").alias("loinc_code"),
        F.col("typedvalue.numericValue.value").cast("double").alias("lab_value"),
        F.col("issueddate").alias("issueddate_raw"),
        F.col("interpretation.standard.primaryDisplay").alias("interp_text"),
    )
    .withColumn("result_date", F.to_date(F.to_timestamp("issueddate_raw")))
    .withColumn("test_name_lc", F.lower(F.coalesce(F.col("test_name"), F.lit(""))))
    .withColumn("interp_lc", F.lower(F.coalesce(F.col("interp_text"), F.lit(""))))
)


# B) APS first diagnosis date (impute from admission if dx missing)


diagnosis_full = (
    diagnosis.join(encounter.select("encounterid", "admission_date"), "encounterid", "left")
    .withColumn(
        "final_dx_date",
        F.when(F.col("dx_date").isNotNull(), F.col("dx_date"))
         .when(F.col("dx_date").isNull() & F.col("admission_date").isNotNull(), F.col("admission_date"))
         .otherwise(F.lit(None).cast("date"))
    )
)

apls_dx = (
    diagnosis_full
    .filter((F.col("icd_code") == COHORT_ICD10) & F.col("final_dx_date").isNotNull())
    .select("personid", F.col("final_dx_date").alias("apls_dx_date"))
    .dropDuplicates(["personid", "apls_dx_date"])
)

apls_first = apls_dx.groupBy("personid").agg(F.min("apls_dx_date").alias("apls_first_date"))



# C) Define anticoagulant class and index date (first anticoagulant after APS dx)


pattern_any = "|".join([fr"\b{re.escape(d)}\b" for d in (WARFARIN_LIST + DOAC_LIST)])

anticoag = (
    meds.filter(F.col("order_date").isNotNull())
        .filter(F.col("drug_name_lc").rlike(pattern_any))
        .withColumn(
            "anticoag_class",
            F.when(F.col("drug_name_lc").rlike("|".join([re.escape(d) for d in WARFARIN_LIST])), "warfarin")
             .when(F.col("drug_name_lc").rlike("|".join([re.escape(d) for d in DOAC_LIST])), "doac")
             .otherwise(None)
        )
        .filter(F.col("anticoag_class").isNotNull())
        .select("personid", "order_date", "anticoag_class")
)

anticoag_after_dx = (
    anticoag.join(apls_first, "personid", "inner")
            .filter(F.col("order_date") >= F.col("apls_first_date"))
)

index_dt = anticoag_after_dx.groupBy("personid").agg(F.min("order_date").alias("index_date"))

# Determine treatment(s) on index_date and exclude dual therapy
tx_on_index = (
    anticoag_after_dx.join(index_dt, "personid", "inner")
                    .filter(F.col("order_date") == F.col("index_date"))
                    .groupBy("personid", "index_date")
                    .agg(F.collect_set("anticoag_class").alias("tx_classes"))
                    .withColumn("n_tx", F.size("tx_classes"))
)

tx_single = (
    tx_on_index.filter(F.col("n_tx") == 1)
               .withColumn("treatment_group", F.element_at("tx_classes", 1))
               .withColumn("treatment_binary", F.when(F.col("treatment_group") == "doac", 1)
                                               .when(F.col("treatment_group") == "warfarin", 0)
                                               .otherwise(None))
               .drop("tx_classes", "n_tx")
)



# D) Adults â‰¥18 at index


cohort_core = (
    apls_first.join(tx_single, "personid", "inner")
              .join(person.select("personid", "birth_date", "gender", "races", "ethnicities"), "personid", "left")
              .withColumn("age_at_index", F.floor(F.months_between(F.col("index_date"), F.col("birth_date")) / 12))
              .filter(F.col("age_at_index") >= 18)
)


# E) Admin censor + require full follow-up (index <= admin - 365) IMPORTANT: fix lit() usage


ADMIN_CENSOR_DATE = F.to_date(F.lit("2025-09-01"))
LAST_ELIGIBLE_INDEX = F.date_sub(ADMIN_CENSOR_DATE, FOLLOWUP_DAYS)

cohort_eligible = cohort_core.filter(F.col("index_date") <= LAST_ELIGIBLE_INDEX)


# F) Outcome: 1-year mortality, time-to-event, censor_date


cohort_with_outcome = (
    cohort_eligible.join(death, "personid", "left")
    .withColumn("censor_date", F.least(F.date_add(F.col("index_date"), FOLLOWUP_DAYS), ADMIN_CENSOR_DATE))
    # death within [index, censor] counts (also guard against death before index)
    .withColumn(
        "event_flag",
        F.when(
            F.col("death_date").isNotNull() &
            (F.col("death_date") >= F.col("index_date")) &
            (F.col("death_date") <= F.col("censor_date")),
            1
        ).otherwise(0)
    )
    .withColumn(
        "time_to_event_days",
        F.when(F.col("event_flag") == 1, F.datediff(F.col("death_date"), F.col("index_date")))
         .otherwise(F.datediff(F.col("censor_date"), F.col("index_date")))
    )
)


# G) MUST-RUN sanity checks BEFORE export


cohort_with_outcome.select(
    F.count("*").alias("N"),
    F.sum("event_flag").alias("deaths_365"),
    F.count(F.when(F.col("death_date").isNotNull(), 1)).alias("any_death_date"),
    F.min("index_date").alias("min_index"),
    F.max("index_date").alias("max_index"),
    F.min("time_to_event_days").alias("min_tte"),
    F.max("time_to_event_days").alias("max_tte"),
).show(truncate=False)

cohort_with_outcome.groupBy("treatment_group").agg(
    F.count("*").alias("n"),
    F.sum("event_flag").alias("deaths_365"),
).show()


cohort_with_outcome_df = cohort_with_outcome.toPandas()



cohort_with_outcome_df.to_csv('apls_data_files/cohort_with_outcome.csv', index=False)


print(cohort_with_outcome_df.shape)
cohort_with_outcome_df.head()


cohort_with_outcome_df['death_date'].count()


dates_df = cohort_with_outcome_df[cohort_with_outcome_df['death_date'].notna()].loc[:,["personid", "index_date", "death_date", "censor_date"]]


dates_df.columns


dates_df["index_date"] = pd.to_datetime(dates_df["index_date"])


dates_df["death_date"] = pd.to_datetime(dates_df["death_date"])
dates_df["censor_date"] = pd.to_datetime(dates_df["censor_date"])


dates_df["death_date"].min()


dates_df["death_date"].max()


dates_df['death-index'] = (dates_df['death_date'] - dates_df['index_date']).dt.days



dates_df.head()


len(dates_df[dates_df["death-index"] <= 365])


len(dates_df[dates_df["death-index"] <= 730])


len(dates_df[dates_df["death-index"] <= 1095])


len(dates_df[dates_df["death-index"] <= 1460])


len(dates_df[dates_df["death-index"] <= 1825])


dates_df["death-index"].quantile([0.25, 0.5, 0.75])


dates_df["death-index"].max()


# Creating datasets for Sensistivity analysis


person_idx_df = pd.read_csv('apls_data_files/person_idx.csv')
print(person_idx_df.shape)
person_idx_df.head()


person_idx_schema = StructType([
    StructField("personid", StringType(), True),
    StructField("age_at_index", FloatType(), True),
    StructField("gender", StringType(), True),
    StructField("races", StringType(), True),
    StructField("ethnicities", StringType(), True) # Or DoubleType() if appropriate
    ])
person_idx = spark.createDataFrame(person_idx_df, schema=person_idx_schema)
person_idx.show(5, truncate=False)


comorb_flags_df = pd.read_csv('apls_data_files/comorb_flags.csv')
comorb_flags_df['comorb_count'] = comorb_flags_df.sum(axis=1)
print(comorb_flags_df.shape)
comorb_flags_df.head()


comorb_flags = spark.createDataFrame(comorb_flags_df)
comorb_flags.show(5, truncate=False)


comorb_count_1 = comorb_flags.select("personid", "comorb_count")
comorb_count_1.show()


comorb_flags = comorb_flags.drop("comorb_count")


comorb_flags.show(5)


antibody_flags_df = pd.read_csv('apls_data_files/antibody_flags.csv')
print(antibody_flags_df.shape)
antibody_flags_df.head()


antibody_flags = spark.createDataFrame(antibody_flags_df)
antibody_flags.show(5, truncate=False)


labs_wide_df = pd.read_csv('apls_data_files/labs_pivot.csv')
print(labs_wide_df.shape)
labs_wide_df.head()


labs_wide_schema = StructType([
    StructField("personid", StringType(), True), 
    StructField("inr_date", StringType(), True),
    StructField("inr_value", FloatType(), True), 
    StructField("platelet_date", StringType(), True),  
    StructField("platelet_value", FloatType(), True), 
    StructField("creatinine_date", StringType(), True),  
    StructField("creatinine_value", FloatType(), True),
    ])

labs_pivot = spark.createDataFrame(labs_wide_df, schema=labs_wide_schema)
print(labs_pivot.count())
labs_pivot.show(5, truncate=False)



ADMIN_CENSOR_DATE = "2025-09-01"

# Sensitivity horizons
HORIZONS = {
    "primary_1y": 365,
    "sens_2y": 730,
    "sens_3y": 1095,
    "sens_4y": 1460,
    "sens_5y": 1825
}

# ----------------------------
# Helpers
# ----------------------------
def build_anticoag_meds(meds_df):
    """
    meds_df columns assumed:
      personid, drug_name (optional), drug_name_lc, order_date (date)
    returns: personid, order_date, anticoag_class
    """
    # robust word-boundary pattern
    all_drugs = WARFARIN_LIST + DOAC_LIST
    pattern_any = "|".join([fr"\b{re.escape(d.lower())}\b" for d in all_drugs])
    pattern_warf = "|".join([fr"\b{re.escape(d.lower())}\b" for d in WARFARIN_LIST])
    pattern_doac = "|".join([fr"\b{re.escape(d.lower())}\b" for d in DOAC_LIST])

    anticoag_meds = (
        meds_df
        .filter(F.col("order_date").isNotNull())
        .filter(F.col("drug_name_lc").rlike(pattern_any))
        .withColumn(
            "anticoag_class",
            F.when(F.col("drug_name_lc").rlike(pattern_warf), F.lit("warfarin"))
             .when(F.col("drug_name_lc").rlike(pattern_doac), F.lit("doac"))
        )
        .filter(F.col("anticoag_class").isNotNull())
        .select("personid", "order_date", "anticoag_class")
    )
    return anticoag_meds


def build_index_and_treatment(apls_first_df, anticoag_meds_df):
    """
    Index = first anticoagulant AFTER APS diagnosis.
    Treatment = anticoag class dispensed ON index date.
    Exclude dual therapy on index date (must have exactly 1 class).
    Returns: cohort(personid, apls_first_date, index_date, first_anticoag_date),
             treatment(personid, treatment_group, treatment_binary)
    """
    # after APS dx
    anticoag_after_dx = (
        anticoag_meds_df
        .join(apls_first_df, "personid", "inner")
        .filter(F.col("order_date") >= F.col("apls_first_date"))
    )

    # index date = first order_date after dx
    idx = (
        anticoag_after_dx
        .groupBy("personid")
        .agg(F.min("order_date").alias("index_date"))
    )

    # treatment classes on index date
    tx_on_index = (
        anticoag_after_dx.join(idx, "personid", "inner")
        .filter(F.col("order_date") == F.col("index_date"))
        .groupBy("personid", "index_date")
        .agg(F.collect_set("anticoag_class").alias("tx_classes"))
        .withColumn("n_tx_classes", F.size("tx_classes"))
    )

    # exclude dual therapy at index
    tx_single = (
        tx_on_index
        .filter(F.col("n_tx_classes") == 1)
        .withColumn("treatment_group", F.element_at("tx_classes", 1))
        .select("personid", "index_date", "treatment_group")
    )

    cohort = (
        apls_first_df
        .join(tx_single.select("personid", "index_date"), "personid", "inner")
        .withColumn("first_anticoag_date", F.col("index_date"))
        .select("personid", "apls_first_date", "index_date", "first_anticoag_date")
    )

    treatment = (
        tx_single
        .withColumn(
            "treatment_binary",
            F.when(F.col("treatment_group") == "doac", F.lit(1))
             .when(F.col("treatment_group") == "warfarin", F.lit(0))
        )
        .select("personid", "treatment_group", "treatment_binary")
    )

    return cohort, treatment


def add_fixed_horizon_outcome(cohort_df, death_df, horizon_days, admin_censor_date_str):
    admin_censor = F.to_date(F.lit(admin_censor_date_str))
    horizon_days = int(horizon_days)

    cohort_out = (
        cohort_df
        .join(death_df.select("personid", "death_date"), "personid", "left")
        .withColumn("death_date", F.to_date("death_date"))
        .withColumn("censor_date_h", F.date_add(F.col("index_date"), horizon_days))
        .withColumn("admin_censor_date", admin_censor)
        .withColumn("censor_date", F.least(F.col("censor_date_h"), F.col("admin_censor_date")))
        .withColumn(
            "event_flag",
            F.when(
                F.col("death_date").isNotNull() &
                (F.col("death_date") <= F.col("censor_date")),
                F.lit(1)
            ).otherwise(F.lit(0))
        )
        .withColumn(
            "time_to_event_days",
            F.when(
                F.col("event_flag") == 1,
                F.greatest(F.datediff(F.col("death_date"), F.col("index_date")), F.lit(0))
            ).otherwise(F.datediff(F.col("censor_date"), F.col("index_date")))
        )
        .drop("censor_date_h", "admin_censor_date")
    )
    return cohort_out


def restrict_full_followup(cohort_df, horizon_days, admin_censor_date_str):
    """
    Restrict index_date <= admin_censor_date - horizon_days
    """
    admin_censor = F.to_date(F.lit(admin_censor_date_str))
    last_eligible = F.date_sub(admin_censor, int(horizon_days))
    return cohort_df.filter(F.col("index_date") <= last_eligible)


def restrict_adults(person_idx_df, cohort_df):
    """
    Restrict to age_at_index >= 18
    """
    return (
        cohort_df
        .join(person_idx_df.select("personid", "age_at_index"), "personid", "inner")
        .filter(F.col("age_at_index") >= 18)
        .drop("age_at_index")
    )


def build_analytic_dataset(
    label,
    horizon_days,
    apls_first_df,
    anticoag_meds_df,
    person_idx_df,
    death_df,
    comorb_flags_df,
    comorb_count_df,
    antibody_flags_df=None,
    labs_pivot_df=None,
    include_labs=False
):
    """
    Returns a single analytic DataFrame for a given horizon.

    Minimum output columns:
      personid, apls_first_date, first_anticoag_date, index_date,
      death_date, censor_date, event_flag, time_to_event_days,
      age_at_index, gender, races, ethnicities,
      treatment_group, treatment_binary,
      comorb flags, comorb_count,
      + (optional) labs + antibody flags
    """

    # index + treatment
    cohort, treatment = build_index_and_treatment(apls_first_df, anticoag_meds_df)

    # restrict for full follow-up under admin censoring at this horizon
    cohort = restrict_full_followup(cohort, horizon_days, ADMIN_CENSOR_DATE)

    # restrict to adults >=18
    cohort = restrict_adults(person_idx_df, cohort)

    # outcomes
    cohort_out = add_fixed_horizon_outcome(cohort, death_df, horizon_days, ADMIN_CENSOR_DATE)

    # assemble baseline covariates
    analytic = (
        cohort_out
        .join(person_idx_df, "personid", "left")
        .join(treatment, "personid", "left")
        .join(comorb_flags_df, "personid", "left")
        .join(comorb_count_df, "personid", "left")
        .fillna({"comorb_count": 0})
    )
    
     # enforce APS diagnosis occurs on/before index (defensive)
    analytic = analytic.filter(F.col("apls_first_date") <= F.col("index_date"))

    # comorbidity NA -> 0 (per your plan)
    comorb_cols = [
    "htn","dm","dyslipidemia","obesity","tobacco",
    "stroke_tia","mi_cad","pad","prior_vte",
    "ckd","liver_dz","cancer","copd","heart_failure",
    "atrial_fib","valvular","sle",
    "prior_major_bleed","pud","anemia"
    ]
    analytic = analytic.fillna({c: 0 for c in comorb_cols})

    # QC flag: death_date < index_date (should be rare; often date-imputation artifact)
    analytic = analytic.withColumn(
        "death_before_index_flag",
        F.when(F.col("death_date").isNotNull() & (F.col("death_date") < F.col("index_date")), F.lit(1)).otherwise(F.lit(0))
    )
    
    # antibody flags (optional but usually good to keep if you already have them)
    if antibody_flags_df is not None:
        analytic = analytic.join(antibody_flags_df, "personid", "left")
        # if missing flags, treat as 0 unless you want an "tested" indicator
        for c in ["acl_pos", "b2gpi_pos", "la_pos", "triple_positive"]:
            if c in analytic.columns:
                analytic = analytic.fillna({c: 0})

    # labs only if requested
    if include_labs and (labs_pivot_df is not None):
        analytic = analytic.join(labs_pivot_df, "personid", "left")

    # sanity: drop anyone without defined treatment
    analytic = analytic.filter(F.col("treatment_binary").isin([0, 1]))

    return analytic


# ============================
# Example usage
# ============================

# --- You already have these DataFrames in your pipeline ---
# apls_first: personid, apls_first_date
# meds: with drug_name_lc, order_date
# person_idx: personid, age_at_index, gender, races, ethnicities
# death: personid, death_date
# comorb_flags: personid + htn/dm/... columns
# comorb_count: personid, comorb_count
# antibody_flags: personid, acl_pos, b2gpi_pos, la_pos, triple_positive
# labs_pivot: personid, inr_date/inr_value, platelet_date/value, creatinine_date/value

anticoag_meds = build_anticoag_meds(meds)


df_1y = build_analytic_dataset(
    label="primary_1y",
    horizon_days=HORIZONS["primary_1y"],
    apls_first_df=apls_first,
    anticoag_meds_df=anticoag_meds,
    person_idx_df=person_idx,
    death_df=death,
    comorb_flags_df=comorb_flags,
    comorb_count_df=comorb_count_1,
    antibody_flags_df=antibody_flags,
    labs_pivot_df=labs_pivot,
    include_labs=False  # primary without labs (per your plan)
)

# optional: primary with labs (if you want it)
df_1y_labs = build_analytic_dataset(
    label="primary_1y_labs",
    horizon_days=HORIZONS["primary_1y"],
    apls_first_df=apls_first,
    anticoag_meds_df=anticoag_meds,
    person_idx_df=person_idx,
    death_df=death,
    comorb_flags_df=comorb_flags,
    comorb_count_df=comorb_count_1,
    antibody_flags_df=antibody_flags,
    labs_pivot_df=labs_pivot,
    include_labs=True
)


# 2-year dataset (no labs by default)
df_2y = build_analytic_dataset(
    label="sens_2y",
    horizon_days=HORIZONS["sens_2y"],
    apls_first_df=apls_first,
    anticoag_meds_df=anticoag_meds,
    person_idx_df=person_idx,
    death_df=death,
    comorb_flags_df=comorb_flags,
    comorb_count_df=comorb_count_1,
    antibody_flags_df=antibody_flags,
    labs_pivot_df=labs_pivot,
    include_labs=False
)

# 3-year dataset (no labs by default)
df_3y = build_analytic_dataset(
    label="sens_3y",
    horizon_days=HORIZONS["sens_3y"],
    apls_first_df=apls_first,
    anticoag_meds_df=anticoag_meds,
    person_idx_df=person_idx,
    death_df=death,
    comorb_flags_df=comorb_flags,
    comorb_count_df=comorb_count_1,
    antibody_flags_df=antibody_flags,
    labs_pivot_df=labs_pivot,
    include_labs=False
)

# 4-year dataset (no labs by default)
df_4y = build_analytic_dataset(
    label="sens_4y",
    horizon_days=HORIZONS["sens_4y"],
    apls_first_df=apls_first,
    anticoag_meds_df=anticoag_meds,
    person_idx_df=person_idx,
    death_df=death,
    comorb_flags_df=comorb_flags,
    comorb_count_df=comorb_count_1,
    antibody_flags_df=antibody_flags,
    labs_pivot_df=labs_pivot,
    include_labs=False
)

# 5-year dataset (no labs by default)
df_5y = build_analytic_dataset(
    label="sens_5y",
    horizon_days=HORIZONS["sens_5y"],
    apls_first_df=apls_first,
    anticoag_meds_df=anticoag_meds,
    person_idx_df=person_idx,
    death_df=death,
    comorb_flags_df=comorb_flags,
    comorb_count_df=comorb_count_1,
    antibody_flags_df=antibody_flags,
    labs_pivot_df=labs_pivot,
    include_labs=False
)

# If you ALSO want versions that include labs (optional):
df_2y_labs = build_analytic_dataset(
    label="sens_2y_labs",
    horizon_days=HORIZONS["sens_2y"],
    apls_first_df=apls_first,
    anticoag_meds_df=anticoag_meds,
    person_idx_df=person_idx,
    death_df=death,
    comorb_flags_df=comorb_flags,
    comorb_count_df=comorb_count_1,
    antibody_flags_df=antibody_flags,
    labs_pivot_df=labs_pivot,
    include_labs=True
)

df_3y_labs = build_analytic_dataset(
    label="sens_3y_labs",
    horizon_days=HORIZONS["sens_3y"],
    apls_first_df=apls_first,
    anticoag_meds_df=anticoag_meds,
    person_idx_df=person_idx,
    death_df=death,
    comorb_flags_df=comorb_flags,
    comorb_count_df=comorb_count_1,
    antibody_flags_df=antibody_flags,
    labs_pivot_df=labs_pivot,
    include_labs=True
)

df_4y_labs = build_analytic_dataset(
    label="sens_4y_labs",
    horizon_days=HORIZONS["sens_4y"],
    apls_first_df=apls_first,
    anticoag_meds_df=anticoag_meds,
    person_idx_df=person_idx,
    death_df=death,
    comorb_flags_df=comorb_flags,
    comorb_count_df=comorb_count_1,
    antibody_flags_df=antibody_flags,
    labs_pivot_df=labs_pivot,
    include_labs=True
)

df_5y_labs = build_analytic_dataset(
    label="sens_5y_labs",
    horizon_days=HORIZONS["sens_5y"],
    apls_first_df=apls_first,
    anticoag_meds_df=anticoag_meds,
    person_idx_df=person_idx,
    death_df=death,
    comorb_flags_df=comorb_flags,
    comorb_count_df=comorb_count_1,
    antibody_flags_df=antibody_flags,
    labs_pivot_df=labs_pivot,
    include_labs=True
)


df_1y_df = df_1y.toPandas()
df_1y_df.to_csv("apls_data_files/df_1y_df.csv", index=False)


df_1y_labs_df = df_1y_labs.toPandas()
df_1y_labs_df.to_csv("apls_data_files/df_1y_labs.csv", index=False)


df_2y_df = df_2y.toPandas()
df_2y_df.to_csv("apls_data_files/df_2y_df.csv", index=False)




df_3y_df = df_3y.toPandas()
df_3y_df.to_csv("apls_data_files/df_3y_df.csv", index=False)


df_4y_df = df_4y.toPandas()
df_4y_df.to_csv("apls_data_files/df_4y_df.csv", index=False)


df_5y_df = df_5y.toPandas()
df_5y_df.to_csv("apls_data_files/df_5y_df.csv", index=False)




df_2y_labs_df = df_2y_labs.toPandas()
df_2y_labs_df.to_csv("apls_data_files/df_2y_labs.csv", index=False)




df_3y_labs_df = df_3y_labs.toPandas()
df_3y_labs_df.to_csv("apls_data_files/df_3y_labs.csv", index=False)


df_4y_labs_df = df_4y_labs.toPandas()
df_4y_labs_df.to_csv("apls_data_files/df_4y_labs.csv", index=False)


df_5y_labs_df = df_5y_labs.toPandas()
df_5y_labs_df.to_csv("apls_data_files/df_5y_labs_df.csv", index=False)


type(labs_pivot)


print(type(apls_first))
print(type(anticoag_meds))
print(type(person_idx))
print(type(death))
print(type(comorb_flags))
print(type(comorb_count_1))
print(type(antibody_flags))
