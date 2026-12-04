# Exported from Jupyter notebook "apls_consort_numbers" (Oracle Health Real-World Data environment, PySpark).
# Code only: cell outputs removed; spot-check lookups of individual patient IDs removed.

from pyspark.sql import SparkSession

conf = SparkConf() \
    .set("spark.executor.instances", "16") \
    .set("spark.executor.cores", "5") \
    .set("spark.executor.memory", "30g")\
    .set("spark.driver.memory", "30g")\
    .set("spark.driver.maxResultSize", "30g")

spark = SparkSession.builder.config(conf=conf).getOrCreate()
spark.conf.set("spark.sql.broadcastTimeout", 60000)


import pandas as pd
import re
from pyspark.sql import functions as F, Window
from pyspark.sql.functions import col, lower, desc, countDistinct, broadcast, split, explode, posexplode, element_at, size, lower
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, FloatType, IntegerType

# Set a style for the plots



# ============================================
# CONSORT / Attrition counts for APS cohort
# Steps:
#   1) APS dx identified
#   2) Any anticoagulant AFTER APS dx
#   3) Eligible index date by horizon (full follow-up under admin censor)
#   4) Exclude dual therapy on index date (keep single-class)
#   5) Restrict to adults >=18 at index
#   6) Final analytic N (has defined treatment_binary)
# Outputs:
#   - console table of counts
#   - optional Spark DataFrame with counts per horizon
# ============================================



# ----------------------------
# User-configurable settings
# ----------------------------
COHORT_ICD10 = "D68.61"
ADMIN_CENSOR_DATE = "2025-09-01"

HORIZONS = {
    #"primary_1y": 365,
    #"sens_2y": 730,
    #"sens_3y": 1095,
    "sens_4y": 1460,
    #"sens_5y": 1825
}

WARFARIN_LIST = ["warfarin", "coumadin", "jantoven"]
DOAC_LIST     = ["apixaban", "rivaroxaban", "dabigatran", "edoxaban"]

# ----------------------------
# Helper functions
# ----------------------------
def build_apls_first(diagnosis_df, encounter_df=None):
    """
    diagnosis_df must have: personid, encounterid, icd_code, diagnosis_date_raw
    encounter_df (optional) must have: encounterid, admission_date
    Returns: apls_first(personid, apls_first_date)
    """
    dx = (diagnosis_df
          .withColumn("dx_ts", F.to_timestamp("diagnosis_date_raw"))
          .withColumn("dx_date", F.to_date("dx_ts")))

    if encounter_df is not None:
        dx = dx.join(encounter_df.select("encounterid", "admission_date"), "encounterid", "left")
        dx = dx.withColumn(
            "final_dx_date",
            F.when(F.col("dx_date").isNotNull(), F.col("dx_date"))
             .when(F.col("dx_date").isNull() & F.col("admission_date").isNotNull(), F.col("admission_date"))
             .otherwise(None)
        )
        dx = dx.drop("dx_ts", "dx_date").withColumnRenamed("final_dx_date", "dx_date")

    apls_dx = (dx.filter(F.col("icd_code") == COHORT_ICD10)
                 .filter(F.col("dx_date").isNotNull())
                 .dropDuplicates(["personid", "dx_date"])
                 .withColumnRenamed("dx_date", "apls_dx_date"))

    apls_first = apls_dx.groupBy("personid").agg(F.min("apls_dx_date").alias("apls_first_date"))
    return apls_first


def build_person_idx(person_df, apls_first_df, meds_df):
    """
    Build age_at_index based on index_date later (not here).
    This returns person baseline demographics + birth_date.
    person_df must have: personid, yearofbirth, gender, races, ethnicities
    """
    person = (person_df
              .dropDuplicates(["personid"])
              .withColumn("birth_date", F.to_date(F.concat(F.col("yearofbirth"), F.lit("-01-01"))))
              .select("personid", "birth_date", "gender", "races", "ethnicities"))
    return person


def build_anticoag_meds(meds_df):
    """
    meds_df must have: personid, drug_name_lc, order_date (date)
    Returns: anticoag_meds(personid, order_date, anticoag_class)
    """
    all_drugs = WARFARIN_LIST + DOAC_LIST
    pattern_any  = "|".join([fr"\b{re.escape(d.lower())}\b" for d in all_drugs])
    pattern_warf = "|".join([fr"\b{re.escape(d.lower())}\b" for d in WARFARIN_LIST])
    pattern_doac = "|".join([fr"\b{re.escape(d.lower())}\b" for d in DOAC_LIST])

    anticoag_meds = (
        meds_df
        .filter(F.col("order_date").isNotNull())
        .filter(F.col("drug_name_lc").isNotNull())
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


def build_index_and_tx(apls_first_df, anticoag_meds_df):
    """
    Index = first anticoagulant AFTER APS dx.
    Compute classes on index date and classify:
      - tx_any: any anticoag after dx (personid)
      - idx: index_date for each person (personid, index_date)
      - tx_on_index: personid, index_date, tx_classes(set), n_tx_classes
      - tx_single: only n_tx_classes==1, has treatment_group, treatment_binary
    """
    anticoag_after_dx = (
        anticoag_meds_df
        .join(apls_first_df, "personid", "inner")
        .filter(F.col("order_date") >= F.col("apls_first_date"))
        .select("personid", "apls_first_date", "order_date", "anticoag_class")
    )

    tx_any = anticoag_after_dx.select("personid").dropDuplicates()

    idx = anticoag_after_dx.groupBy("personid").agg(F.min("order_date").alias("index_date"))

    tx_on_index = (
        anticoag_after_dx.join(idx, "personid", "inner")
        .filter(F.col("order_date") == F.col("index_date"))
        .groupBy("personid", "index_date")
        .agg(F.collect_set("anticoag_class").alias("tx_classes"))
        .withColumn("n_tx_classes", F.size("tx_classes"))
    )

    tx_single = (
        tx_on_index
        .filter(F.col("n_tx_classes") == 1)
        .withColumn("treatment_group", F.element_at("tx_classes", 1))
        .withColumn(
            "treatment_binary",
            F.when(F.col("treatment_group") == "doac", F.lit(1))
             .when(F.col("treatment_group") == "warfarin", F.lit(0))
        )
        .select("personid", "index_date", "treatment_group", "treatment_binary")
    )

    return tx_any, idx, tx_on_index, tx_single


def restrict_full_followup(idx_df, horizon_days, admin_censor_date_str):
    """
    Keep index_date <= admin_censor_date - horizon_days
    """
    admin_censor = F.to_date(F.lit(admin_censor_date_str))
    last_eligible = F.date_sub(admin_censor, int(horizon_days))
    return idx_df.filter(F.col("index_date") <= last_eligible)


def add_age_at_index(tx_df, person_df):
    """
    tx_df must have personid, index_date
    person_df must have personid, birth_date
    Returns: tx with age_at_index
    """
    out = (tx_df.join(person_df.select("personid", "birth_date"), "personid", "left")
              .withColumn("age_at_index", F.floor(F.months_between(F.col("index_date"), F.col("birth_date")) / 12))
              .drop("birth_date"))
    return out


# ----------------------------
# Load source tables (edit if your table/col names differ)
# ----------------------------
# Assume current DB already set.
person_df = spark.table("real_world_data_ed_aug_2025.demographics").select(
    "personid", "yearofbirth", "gender", "races", "ethnicities"
)

encounter_df = spark.table("real_world_data_ed_aug_2025.encounter").select(
    "encounterid",
    F.to_date(F.to_timestamp(F.col("actualarrivaldate"))).alias("admission_date")
)

diagnosis_df = spark.table("real_world_data_ed_aug_2025.condition").select(
    "personid",
    "encounterid",
    F.col("conditioncode.standard.id").alias("icd_code"),
    F.col("effectivedate").alias("diagnosis_date_raw")
)

meds_df = (spark.table("real_world_data_ed_aug_2025.medication").select(
    "personid",
    F.col("drugcode.standard.primaryDisplay").alias("drug_name"),
    F.col("startdate").alias("order_date_raw")
).withColumn("order_date", F.to_date(F.to_timestamp("order_date_raw")))
 .withColumn("drug_name_lc", F.lower(F.coalesce(F.col("drug_name"), F.lit(""))))
 .select("personid", "drug_name_lc", "order_date"))

# ----------------------------
# Build APS cohort, meds, index, tx
# ----------------------------
apls_first = build_apls_first(diagnosis_df, encounter_df=encounter_df)
print("apls_first is built ...")
anticoag_meds = build_anticoag_meds(meds_df)
print('anticoag_meds is built...')
tx_any, idx, tx_on_index, tx_single = build_index_and_tx(apls_first, anticoag_meds)

# person baseline (birth_date etc.)
person_base = (person_df.dropDuplicates(["personid"])
               .withColumn("birth_date", F.to_date(F.concat(F.col("yearofbirth"), F.lit("-01-01"))))
               .select("personid", "birth_date"))

# ----------------------------
# STEP 1 count (APS dx)
# ----------------------------
print("Starting STEP 1 count ...")
#n_apls_dx = apls_first.select("personid").distinct().count()
#print(f"n_apls_dx:{n_apls_dx}")

# STEP 2 count (any anticoag after dx)
print("Starting STEP 2 count ...")
#n_any_anticoag_after_dx = tx_any.select("personid").distinct().count()
#print(f"n_any_anticoag_after_dx:{n_any_anticoag_after_dx}")

# ----------------------------
# Build CONSORT counts per horizon
# ----------------------------
print("Building CONSORT counts per horizon ...")
rows = []
for label, horizon_days in HORIZONS.items():
    horizon_days = int(horizon_days)

    # STEP 3: eligible index by horizon
    print(f"Going thru STEP 3 ... for label:{label}, horizon_days:{horizon_days}")
    idx_eligible = restrict_full_followup(idx, horizon_days, ADMIN_CENSOR_DATE)
    n_idx_eligible = idx_eligible.select("personid").distinct().count()
    print(f"n_idx_eligible:{n_idx_eligible} for label:{label}, horizon_days:{horizon_days}")

    # STEP 4: exclude dual therapy at index (single-class only)
    # Important: apply the horizon eligibility restriction BEFORE counting tx_single
    print(f"Going thru STEP 4 ... for label:{label}, horizon_days:{horizon_days}")

    tx_single_eligible = (tx_single.join(idx_eligible.select("personid", "index_date"), "personid", "inner")
                          .filter(F.col("tx_single.index_date") == F.col("idx_eligible.index_date"))
                          if "tx_single" in tx_single._jdf.toString() else tx_single.join(idx_eligible, "personid", "inner"))
    # The above line is defensive; simplest is:
    tx_single_eligible = tx_single.join(idx_eligible, ["personid", "index_date"], "inner")

    n_single_tx = tx_single_eligible.select("personid").distinct().count()
    print(f"n_single_tx:{n_single_tx} for label:{label}, horizon_days:{horizon_days}")

    
    # STEP 5: restrict adults >=18 at index
    print(f"Going thru STEP 5 ... for label:{label}, horizon_days:{horizon_days}")

    tx_with_age = add_age_at_index(tx_single_eligible, person_base)
    adults = tx_with_age.filter(F.col("age_at_index") >= 18)
    n_adults = adults.select("personid").distinct().count()
    print(f"n_adults:{n_adults} for label:{label}, horizon_days:{horizon_days}")
 

    # STEP 6: final analytic (defined treatment_binary)
    print(f"Going thru STEP 6 ... for label:{label}, horizon_days:{horizon_days}")

    final = adults.filter(F.col("treatment_binary").isin([0, 1]))
    n_final = final.select("personid").distinct().count()
    print(f"n_final:{n_final} for label:{label}, horizon_days:{horizon_days}")

    #rows.append((label, horizon_days, n_apls_dx, n_any_anticoag_after_dx, n_idx_eligible, n_single_tx, n_adults, n_final))
    rows.append((label, horizon_days, n_idx_eligible, n_single_tx, n_adults, n_final))

#consort_counts = spark.createDataFrame(
#    rows,
#    schema=[
#        "analysis",
#        "horizon_days",
#        "step1_apls_dx",
#        "step2_anticoag_after_dx",
#        "step3_eligible_index_full_followup",
#        "step4_single_therapy_on_index",
#        "step5_adults_ge_18",
#        "step6_final_analytic"
#    ]
#)

consort_counts = spark.createDataFrame(
    rows,
    schema=[
        "analysis",
        "horizon_days",
        "step3_eligible_index_full_followup",
        "step4_single_therapy_on_index",
        "step5_adults_ge_18",
        "step6_final_analytic"
    ]
)
print("consort_counts has been created ...")
# ----------------------------
# Display + (optional) save
# ----------------------------
consort_counts.orderBy("horizon_days").show(truncate=False)

# Optional: save as CSV (edit path)
# consort_counts.coalesce(1).write.mode("overwrite").option("header", True).csv("apls_outputs/consort_counts")
#print("creating consort_counts_df ...")
#consort_counts_df = consort_counts.toPandas()
#consort_counts_df.to_csv("consort_counts_df.csv", index=False)
#print("consort_counts_df.csv has been saved")





# apls_first is built ...


# anticoag_meds is built...


# Starting STEP 1 count ...


# n_apls_dx:29990


# Starting STEP 2 count ...


# n_any_anticoag_after_dx:11074


# Building CONSORT counts per horizon ...


# Going thru STEP 3 ... for label:primary_1y, horizon_days:365


# n_idx_eligible:9654 for label:primary_1y, horizon_days:365


# Going thru STEP 4 ... for label:primary_1y, horizon_days:365


# n_single_tx:9629 for label:primary_1y, horizon_days:365


# Going thru STEP 5 ... for label:primary_1y, horizon_days:365


# n_adults:9424 for label:primary_1y, horizon_days:365


# Going thru STEP 6 ... for label:primary_1y, horizon_days:365


# n_final:9424 for label:primary_1y, horizon_days:365


# Going thru STEP 3 ... for label:sens_2y, horizon_days:730


# n_idx_eligible:8328 for label:sens_2y, horizon_days:730


# Going thru STEP 4 ... for label:sens_2y, horizon_days:730


# n_single_tx:8304 for label:sens_2y, horizon_days:730


# Going thru STEP 5 ... for label:sens_2y, horizon_days:730


# n_adults:8120 for label:sens_2y, horizon_days:730


# Going thru STEP 6 ... for label:sens_2y, horizon_days:730


# n_final:8120 for label:sens_2y, horizon_days:730


# Going thru STEP 3 ... for label:sens_3y, horizon_days:1095


# n_idx_eligible:7078 for label:sens_3y, horizon_days:1095


# Going thru STEP 4 ... for label:sens_3y, horizon_days:1095


# n_single_tx:7061 for label:sens_3y, horizon_days:1095


# Going thru STEP 5 ... for label:sens_3y, horizon_days:1095


# n_adults:6914 for label:sens_3y, horizon_days:1095


# Going thru STEP 6 ... for label:sens_3y, horizon_days:1095


# n_final:6914 for label:sens_3y, horizon_days:1095


# Going thru STEP 3 ... for label:sens_4y, horizon_days:1460


# n_idx_eligible:5888 for label:sens_4y, horizon_days:1460


# Going thru STEP 4 ... for label:sens_4y, horizon_days:1460


# n_single_tx:5874 for label:sens_4y, horizon_days:1460


# Going thru STEP 5 ... for label:sens_4y, horizon_days:1460


# n_adults:5755 for label:sens_4y, horizon_days:1460


# Going thru STEP 3 ... for label:sens_5y, horizon_days:1825


# n_idx_eligible:4690 for label:sens_5y, horizon_days:1825


# Going thru STEP 4 ... for label:sens_5y, horizon_days:18253


# n_single_tx:4678 for label:sens_5y, horizon_days:1825


# Going thru STEP 5 ... for label:sens_5y, horizon_days:1825


# n_adults:4578 for label:sens_5y, horizon_days:1825


# Going thru STEP 6 ... for label:sens_5y, horizon_days:1825


# n_final:4578 for label:sens_5y, horizon_days:1825


# ----------------------------
# Optional: also report how many were dual therapy at index (per horizon)
# ----------------------------
dual_rows = []
for label, horizon_days in HORIZONS.items():
    horizon_days = int(horizon_days)
    idx_eligible = restrict_full_followup(idx, horizon_days, ADMIN_CENSOR_DATE)

    tx_on_index_eligible = tx_on_index.join(idx_eligible, ["personid", "index_date"], "inner")
    n_index_any = tx_on_index_eligible.select("personid").distinct().count()

    n_dual = tx_on_index_eligible.filter(F.col("n_tx_classes") > 1).select("personid").distinct().count()
    n_single = tx_on_index_eligible.filter(F.col("n_tx_classes") == 1).select("personid").distinct().count()

    dual_rows.append((label, horizon_days, n_index_any, n_single, n_dual))

dual_summary = spark.createDataFrame(
    dual_rows,
    ["analysis", "horizon_days", "index_has_any_txclass", "index_single_class", "index_dual_or_more"]
)

dual_summary.orderBy("horizon_days").show(truncate=False)
