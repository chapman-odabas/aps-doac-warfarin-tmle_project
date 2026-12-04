# Exported from Jupyter notebook "data_extraction_clean" (Oracle Health Real-World Data environment, PySpark).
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


# Select the database to use


spark.catalog.setCurrentDatabase("real_world_data_ed_aug_2025")
spark.sql("use real_world_data_ed_aug_2025")


# Parameters


COHORT_ICD10 = "D68.61"  # APLS ICD-10 code
BASELINE_LOOKBACK_DAYS = 365
LAB_BASELINE_DAYS = 90
FOLLOWUP_DAYS = 365


WARFARIN_LIST = ["warfarin", "coumadin", "jantoven"]
DOAC_LIST = ["apixaban", "rivaroxaban", "dabigatran", "edoxaban"]


# Load Reference Tables


# Person


person = spark.table("real_world_data_ed_aug_2025.demographics").select(
    "personid", "yearofbirth", "gender", "races", "ethnicities"
).dropDuplicates(["personid"]) \
 .withColumn("birth_date", F.to_date(F.concat(F.col("yearofbirth"), F.lit("-01-01"))))  # approximate mid-year birthdate


# Death


death = spark.table("real_world_data_ed_aug_2025.demographics").select(
    "personid", F.col("dateofdeath").alias("death_date_raw")
).dropDuplicates(["personid"]) \
 .withColumn("death_date", F.to_date(F.to_timestamp("death_date_raw"))) \
 .select("personid", "death_date")


# 1) Define admin censor date as max observed death date (conservative mortality ascertainment window)
admin_censor_date = F.lit("2025-09-01").cast("date")
print(admin_censor_date)

# 2) Latest eligible index date for full 365-day follow-up
last_eligible_index = F.date_sub(F.lit(admin_censor_date), FOLLOWUP_DAYS)
print(last_eligible_index)


# Encounter


encounter = spark.table("real_world_data_ed_aug_2025.encounter").select(
    "encounterid", "personid",
    F.to_date(F.to_timestamp(F.col("actualarrivaldate"))).alias("admission_date"),
    F.to_date(F.to_timestamp(F.col("dischargedate"))).alias("discharge_date")
)


# Diagnosis


diagnosis = spark.table("real_world_data_ed_aug_2025.condition").select(
    "personid",
    "encounterid",
    F.col("conditioncode.standard.id").alias("icd_code"),
    F.col("effectivedate").alias("diagnosis_date_raw")
).withColumn("dx_ts", F.to_timestamp("diagnosis_date_raw")) \
 .withColumn("dx_date", F.to_date("dx_ts"))



# Medications


meds = spark.table("real_world_data_ed_aug_2025.medication").select(
    "personid",
    "encounterid",
    F.col("drugcode.standard.primaryDisplay").alias("drug_name"),
    F.col("drugcode.standard.id").alias("drug_code"),
    F.col("startdate").alias("order_date_raw")
).withColumn("drug_name_lc", F.lower(F.coalesce(F.col("drug_name"), F.lit("")))) \
 .withColumn("order_date", F.to_date(F.to_timestamp("order_date_raw")))



# Labs


labs = spark.table("real_world_data_ed_aug_2025.lab").select(
    "personid",
    F.col("labcode.standard.primaryDisplay").alias("test_name"),
    F.col("labcode.standard.id").alias("loinc_code"),
    F.col("typedvalue.numericValue.value").cast("double").alias("lab_value"),
    F.col("issueddate").alias("issueddate_raw"),
    #F.col("typedvalue.textValue.value").alias("value_text"),
    F.col("interpretation.standard.primaryDisplay").alias("interp_text")
).withColumn("result_date", F.to_date(F.to_timestamp("issueddate_raw"))) \
 .drop("issueddate_raw") \
 .withColumn("test_name", F.lower(F.col("test_name"))) \
 .withColumn("interp_text", F.lower(F.col("interp_text"))) \
 .withColumn("test_name_lc", F.lower(F.coalesce(F.col("test_name"), F.lit(""))))





# Identify APLS patients


diagnosis_full = diagnosis.join(
    encounter.select("encounterid", "admission_date"),
    on="encounterid",
    how="left"
)


diagnosis_full = diagnosis_full.withColumn(
    "final_dx_date",
    F.when(F.col("dx_date").isNotNull(), F.col("dx_date"))
     .when(F.col("dx_date").isNull() & F.col("admission_date").isNotNull(),
           F.col("admission_date"))
     .otherwise(None)
)


diagnosis_full = diagnosis_full.withColumn(
    "dx_date_imputed",
    F.when(
        F.col("dx_date").isNull() & F.col("admission_date").isNotNull(),
        1
    ).otherwise(0)
)


apls_dx = diagnosis_full.filter(F.col("icd_code") == COHORT_ICD10) \
    .filter(F.col("final_dx_date").isNotNull()) \
    .dropDuplicates(["personid", "final_dx_date"]) \
    .withColumnRenamed("final_dx_date", "apls_dx_date")


apls_dx.select("personid").count()


# Find first anticoagulant after APLS diagnosis


apls_first = apls_dx.groupBy("personid").agg(F.min("apls_dx_date").alias("apls_first_date"))



apls_first.printSchema()


apls_first.select("personid").count()


apls_first_df = apls_first.toPandas()
apls_first_df.to_csv('apls_data_files/apls_first_df.csv', index=False)


# Anticoagulant Exposure [Adjsuting for prior anticoagulant exposure]


WARFARIN_LIST = ["warfarin", "coumadin", "jantoven"]
DOAC_LIST = ["apixaban", "rivaroxaban", "dabigatran", "edoxaban"]

anticoag = (
    meds
    .withColumn("drug_lc", F.lower(F.col("drug_name")))
    .withColumn(
        "anticoag_class",
        F.when(F.col("drug_lc").isin(WARFARIN_LIST), "warfarin")
         .when(F.col("drug_lc").isin(DOAC_LIST), "doac")
    )
    .filter(F.col("anticoag_class").isNotNull())
    .select("personid", "anticoag_class", "order_date_raw")
)

first_anticoag_by_class = (
    anticoag
    .groupBy("personid", "anticoag_class")
    .agg(F.min("order_date_raw").alias("first_anticoag_date"))
)


first_anticoag_wide = (
    first_anticoag_by_class
    .groupBy("personid")
    .pivot("anticoag_class", ["warfarin", "doac"])
    .agg(F.min("first_anticoag_date"))
    .withColumnRenamed("warfarin", "first_warfarin_date")
    .withColumnRenamed("doac", "first_doac_date")
)


apls_with_anticoag = (
    apls_first
    .join(first_anticoag_wide, "personid", "left")
)


apls_with_anticoag = (
    apls_with_anticoag
    .withColumn(
        "prior_warfarin",
        F.when(F.col("first_warfarin_date") < F.col("apls_first_date"), 1).otherwise(0)
    )
    .withColumn(
        "prior_doac",
        F.when(F.col("first_doac_date") < F.col("apls_first_date"), 1).otherwise(0)
    )
    .withColumn(
        "prior_anticoag_any",
        F.when(
            (F.col("prior_warfarin") == 1) | (F.col("prior_doac") == 1), 1
        ).otherwise(0)
    )
)



apls_with_anticoag = (
    apls_with_anticoag
    .withColumn(
        "first_anticoag_date_any",
        F.least("first_warfarin_date", "first_doac_date")
    )
    .withColumn(
        "days_on_anticoag_pre_dx",
        F.when(
            F.col("first_anticoag_date_any") < F.col("apls_first_date"),
            F.datediff(F.col("apls_first_date"), F.col("first_anticoag_date_any"))
        )
    )
    .fillna({"days_on_anticoag_pre_dx": 0})
)


apls_with_anticoag.show(5, truncate=False)


apls_with_anticoag_df = apls_with_anticoag.toPandas()
apls_with_anticoag_df.to_csv('apls_data_files/apls_with_anticoag.csv', index=False)


# APLS patients list of drugs


apls_patients_meds = apls_first.join(meds, "personid")


apls_patients_meds_after_dx = apls_first.join(apls_patients_meds, "personid").filter(F.col("order_date") >= F.col("apls_first_date"))


apls_patients_meds_after_dx.select("personid").count()


apls_patients_meds_after_dx.show(5, truncate=False)


apls_patients_meds_after_dx = apls_patients_meds_after_dx.dropDuplicates(["drug_name_lc"]).toPandas()


# Establishing the cohort


import re
pattern = "|".join([fr"\b{re.escape(d.lower())}\b" for d in (WARFARIN_LIST + DOAC_LIST)])

anticoag_meds = meds.filter(F.col("drug_name_lc").rlike(pattern)) \
                    .filter(F.col("order_date").isNotNull())


anticoag_after_dx = anticoag_meds.join(apls_first, "personid") \
    .filter(F.col("order_date") >= F.col("apls_first_date"))


anticoag_idx = anticoag_after_dx.groupBy("personid").agg(
    F.min("order_date").alias("first_anticoag_date")
)


cohort = apls_first.join(anticoag_idx, "personid") \
    .withColumn("index_date", F.col("first_anticoag_date")) \
    .filter(F.col("index_date").isNotNull())


cohort_df = cohort.toPandas()
cohort_df.to_csv('apls_data_files/cohort.csv', index=False)


# Treatment group


import re


apls_first_df = pd.read_csv('apls_data_files/apls_first_df.csv', index_col=0)
print(apls_first_df.shape)
apls_first_df.head()


apls_first = spark.createDataFrame(apls_first_df)
apls_first.show(5, truncate=False)


# Build anticoagulant records
pattern = "|".join([fr"\b{re.escape(d.lower())}\b" for d in (WARFARIN_LIST + DOAC_LIST)])

anticoag_meds = (
    meds.filter(F.col("drug_name_lc").rlike(pattern))
        .filter(F.col("order_date").isNotNull())
        .withColumn(
            "anticoag_class",
            F.when(F.col("drug_name_lc").rlike("|".join([re.escape(d.lower()) for d in WARFARIN_LIST])), "warfarin")
             .when(F.col("drug_name_lc").rlike("|".join([re.escape(d.lower()) for d in DOAC_LIST])), "doac")
        )
        .filter(F.col("anticoag_class").isNotNull())
        .select("personid", "order_date", "anticoag_class")
)

# First anticoagulant AFTER APS diagnosis
anticoag_after_dx = (
    anticoag_meds.join(apls_first, "personid", "inner")
                 .filter(F.col("order_date") >= F.col("apls_first_date"))
)

anticoag_idx = anticoag_after_dx.groupBy("personid").agg(
    F.min("order_date").alias("index_date")
)

# Restrict to index dates with full 365-day follow-up under admin censoring
anticoag_idx_eligible = anticoag_idx.filter(F.col("index_date") <= last_eligible_index)

# Determine treatment(s) dispensed on index date
tx_on_index = (
    anticoag_after_dx.join(anticoag_idx_eligible, "personid", "inner")
                    .filter(F.col("order_date") == F.col("index_date"))
                    .groupBy("personid", "index_date")
                    .agg(F.collect_set("anticoag_class").alias("tx_classes"))
                    .withColumn("n_tx_classes", F.size("tx_classes"))
)

# Exclude dual therapy at index date
tx_single = tx_on_index.filter(F.col("n_tx_classes") == 1) \
    .withColumn("treatment_group", F.element_at("tx_classes", 1)) \
    .drop("tx_classes", "n_tx_classes")

# Final cohort with APS date + index date
cohort = apls_first.join(tx_single.select("personid", "index_date"), "personid", "inner") \
    .withColumn("first_anticoag_date", F.col("index_date"))

# Treatment table
treatment = tx_single.select("personid", "treatment_group") \
    .withColumn("treatment_binary",
        F.when(F.col("treatment_group") == "doac", 1)
         .when(F.col("treatment_group") == "warfarin", 0)
         .otherwise(None)
    )



treatment.show(10, truncate=False)


treatment_df = treatment.toPandas()
treatment_df.to_csv('apls_data_files/treatment.csv', index=False)


meds_idx = anticoag_meds.join(cohort, "personid") \
    .filter(F.col("order_date") == F.col("index_date"))
    


treatment = meds_idx.withColumn(
    "treatment_group",
    F.when(F.col("drug_name_lc").rlike("|".join([re.escape(d.lower()) for d in WARFARIN_LIST])), "warfarin")
     .when(F.col("drug_name_lc").rlike("|".join([re.escape(d.lower()) for d in DOAC_LIST])), "doac")
     .otherwise("other")
).select("personid", "treatment_group").dropDuplicates(["personid"])


treatment_df = treatment.toPandas()
treatment_df.to_csv('apls_data_files/treatment_group.csv', index=False)


# Demographics


person_idx = person.join(cohort, "personid") \
    .withColumn("age_at_index", F.floor(F.months_between("index_date", "birth_date") / 12)) \
    .select("personid", "age_at_index", "gender", "races", "ethnicities")


person_idx_df = person_idx.toPandas()
person_idx_df.to_csv('apls_data_files/person_idx.csv', index=False)


# Comorbidities


def prefix_any(colname, prefixes):
    """
    Returns a Column that is True if colname starts with ANY prefix in prefixes
    """
    condition = None
    for p in prefixes:
        expr = F.col(colname).startswith(p)
        condition = expr if condition is None else (condition | expr)
    return condition


COMORBIDITY_PREFIXES = {
    # A) CV/metabolic risk
    "htn": ["I10", "I11", "I12", "I13", "I15"],
    "dm": ["E10", "E11", "E13"],                 # add E14 if your system uses it
    "dyslipidemia": ["E78"],
    "obesity": ["E66"],
    "tobacco": ["F17", "Z72.0", "Z87.891"],      # tobacco use/dependence/history

    # B) Thrombotic phenotype / atherosclerosis
    "stroke_tia": ["I63", "I64", "G45"],         # ischemic stroke + TIA
    "mi_cad": ["I21", "I22", "I25"],             # MI + chronic IHD/CAD
    "pad": ["I70.2", "I73.9", "I74"],            # PAD/embolism; tune based on your coding
    "prior_vte": ["I26", "I80", "I81", "I82"],   # PE, DVT, other venous thromboses

    # C) Kidney/liver
    "ckd": ["N18", "N19", "Z99.2"],              # CKD/ESRD/dialysis status
    "liver_dz": ["K70", "K71", "K72", "K73", "K74", "K76"],  # chronic liver disease/cirrhosis etc.

    # D) Major prognostic comorbidities
    "cancer": ["C"],                             # all malignant neoplasms
    "copd": ["J44"],
    "heart_failure": ["I50"],
    "atrial_fib": ["I48"],
    "valvular": ["I34", "I35", "I36", "I37"],

    # E) Autoimmune context
    "sle": ["M32"],

    # F) Bleeding risk
    "prior_major_bleed": ["I60", "I61", "I62", "K92.2", "K25", "K26", "K27", "K28"],  # ICH/SAH/UGIB proxies
    "pud": ["K25", "K26", "K27", "K28"],
    "anemia": ["D50", "D51", "D52", "D53", "D64"]  # broad anemia categories
}


LOOKBACK_DAYS = 365  # change to 730 for 2-year window

dx = (
    diagnosis
    .select(
        "personid",
        F.to_date(F.col("dx_date")).alias("dx_date"),
        F.upper(F.regexp_replace(F.col("icd_code"), r"[^A-Z0-9\.]", "")).alias("icd10_code")  # sanitize
    )
)

coh = cohort.select("personid", F.to_date("index_date").alias("index_date"))

dx_pre = (
    dx.join(coh, "personid", "inner")
      .filter(F.col("dx_date").isNotNull() & F.col("index_date").isNotNull())
      .filter((F.col("dx_date") <= F.col("index_date")) &
              (F.col("dx_date") >= F.date_sub(F.col("index_date"), LOOKBACK_DAYS)))
)

# Build flags by grouping personid and taking max() of indicator columns
flag_exprs = []
for name, prefixes in COMORBIDITY_PREFIXES.items():
    flag_exprs.append(
        F.max(F.when(prefix_any("icd10_code", prefixes), F.lit(1)).otherwise(F.lit(0))).alias(name)
    )

comorb_flags = dx_pre.groupBy("personid").agg(*flag_exprs)


comorb_flags_df = comorb_flags.toPandas()
comorb_flags_df.to_csv('apls_data_files/comorb_flags.csv', index=False)


# Labs


cohort_df = pd.read_csv('apls_data_files/cohort.csv')
print(cohort_df.shape)
cohort_df.head()


cohort = spark.createDataFrame(cohort_df)
print(cohort.count())
cohort.show(5, truncate=False)


labs_pre = labs.join(cohort.select("personid", "index_date"), "personid") \
    .filter(F.col("result_date").isNotNull()) \
    .filter(
        (F.col("result_date") <= F.col("index_date")) &
        (F.col("result_date") >= F.date_sub(F.col("index_date"), LAB_BASELINE_DAYS))
    )


INR_loincs = ["5902-2"]
platelet_loincs = ["26515-7"]
creatinine_loincs = ["2160-0"]


labs_ranked = (labs_pre
    .filter(F.col("loinc_code").isin(INR_loincs + platelet_loincs + creatinine_loincs))
    .withColumn(
        "rn",
        F.row_number().over(
            Window.partitionBy("personid", "loinc_code").orderBy(F.col("result_date").desc())
        )
    )
    .filter(F.col("rn") == 1)
)


labs_ranked.printSchema()


labs_ranked.count()


labs_wide = labs_ranked.withColumn(
    "test_short",
    F.when(F.col("loinc_code").isin(INR_loincs), "inr")
     .when(F.col("loinc_code").isin(platelet_loincs), "platelet")
     .when(F.col("loinc_code").isin(creatinine_loincs), "creatinine")
     .otherwise("other")
).filter(F.col("test_short").isNotNull()).select("personid", "test_short", "lab_value", "result_date")



labs_pivot_struct = (labs_wide
    .groupBy("personid")
    .pivot("test_short", ["inr", "platelet", "creatinine"])
    .agg(F.first(F.struct(F.col("result_date"), F.col("lab_value"))).alias("lab"))
)


labs_pivot = (labs_pivot_struct
    .select(
        "personid",
        F.col("inr.result_date").alias("inr_date"),
        F.col("inr.lab_value").alias("inr_value"),
        F.col("platelet.result_date").alias("platelet_date"),
        F.col("platelet.lab_value").alias("platelet_value"),
        F.col("creatinine.result_date").alias("creatinine_date"),
        F.col("creatinine.lab_value").alias("creatinine_value"),
    )
)


labs_pivot.printSchema()


labs_pivot.count()


labs_pivot_df = labs_pivot.toPandas()
labs_pivot_df.to_csv('apls_data_files/labs_pivot.csv', index=False)


# Mortality


# Fixed censoring: min(index+365, admin_censor_date)
cohort_with_death = (
    cohort.join(death, "personid", "left")
          .withColumn("death_date", F.to_date("death_date"))
          .withColumn("censor_date_365", F.date_add(F.col("index_date"), FOLLOWUP_DAYS))
          .withColumn("admin_censor_date", F.lit(admin_censor_date).cast("date"))
          .withColumn("censor_date", F.least(F.col("censor_date_365"), F.col("admin_censor_date")))
          .withColumn("event_flag",
              F.when(F.col("death_date").isNotNull() & (F.col("death_date") <= F.col("censor_date")), 1).otherwise(0)
          )
          .withColumn("time_to_event_days",
              F.when(F.col("event_flag") == 1, F.datediff("death_date", "index_date"))
               .otherwise(F.datediff("censor_date", "index_date"))
          )
          .drop("censor_date_365", "admin_censor_date")
)



cohort_with_death_df = cohort_with_death.toPandas()
cohort_with_death_df.to_csv('apls_data_files/cohort_with_death_v2.csv', index=False)


cohort_with_death = cohort.join(death, "personid", "left") \
    .withColumn("death_date", F.to_date("death_date")) \
    .withColumn("censor_date", F.date_add(F.col("index_date"), FOLLOWUP_DAYS)) \
    .withColumn("event_flag",
        F.when(F.col("death_date").isNotNull() & (F.col("death_date") <= F.col("censor_date")), 1).otherwise(0)
    ) \
    .withColumn("time_to_event_days",
        F.when(F.col("event_flag") == 1,
               F.datediff("death_date", "index_date"))
         .otherwise(F.datediff("censor_date", "index_date"))
    )


cohort_with_death_df = cohort_with_death.toPandas()
cohort_with_death_df.to_csv('apls_data_files/cohort_with_death.csv', index=False)


# Antibody flags


# lab names
ACL_TEXT = "anticardiolipin"
B2GPI_TEXT = "beta.?2.?glycoprotein"
LA_TEXT = "lupus anticoagulant"


pos_flag = (
    (F.lower(F.coalesce(F.col("interp_text"), F.lit(""))).rlike("pos|reactive|high")) |
    (F.col("lab_value").isNotNull() & (F.col("lab_value") > 0))
)

labs_pre_ab = (labs_pre
    .withColumn("pos_flag", pos_flag)
    .withColumn("is_acl", F.col("test_name").rlike("(?i)anticardiolipin"))
    .withColumn("is_b2gpi", F.col("test_name").rlike("(?i)beta.?2.?glycoprotein"))
    .withColumn("is_la", F.col("test_name").rlike("(?i)lupus anticoagulant"))
)

acl = labs_pre_ab.filter(F.col("is_acl") & F.col("pos_flag")) \
    .groupBy("personid").count().withColumnRenamed("count", "acl_pos_raw")

b2gpi = labs_pre_ab.filter(F.col("is_b2gpi") & F.col("pos_flag")) \
    .groupBy("personid").count().withColumnRenamed("count", "b2gpi_pos_raw")

la = labs_pre_ab.filter(F.col("is_la") & F.col("pos_flag")) \
    .groupBy("personid").count().withColumnRenamed("count", "la_pos_raw")

antibody_flags = (
    acl.join(b2gpi, "personid", "outer")
       .join(la, "personid", "outer")
       .na.fill(0)
       .withColumn("acl_pos", F.when(F.col("acl_pos_raw") > 0, 1).otherwise(0))
       .withColumn("b2gpi_pos", F.when(F.col("b2gpi_pos_raw") > 0, 1).otherwise(0))
       .withColumn("la_pos", F.when(F.col("la_pos_raw") > 0, 1).otherwise(0))
       .withColumn(
           "triple_positive",
           F.when((F.col("acl_pos") + F.col("b2gpi_pos") + F.col("la_pos") == 3), 1).otherwise(0)
       )
       .select("personid", "acl_pos", "b2gpi_pos", "la_pos", "triple_positive")
       .dropDuplicates(["personid"])
)


acl.select('acl_pos_raw').count()


antibody_flags.printSchema()


multiple_sums_df = antibody_flags.agg(
    F.sum("acl_pos").alias("sum_acl"),
    F.sum("b2gpi_pos").alias("sum_b2gpi"),
    F.sum("la_pos").alias("sum_la_pos"),
    F.sum("triple_positive").alias("sum_triple_positive")
)

multiple_sums_df.show()


antibody_flags_df = antibody_flags.toPandas()
antibody_flags_df.to_csv("apls_data_files/antibody_flags.csv", index=False)


# Looking into Death


12+12


aplx_dx_sel = apls_dx.select("personid", "icd_code", "diagnosis_date_raw", "dx_ts", 
                             "dx_date", "admission_date", "apls_dx_date", "dx_date_imputed"
                            ).dropDuplicates(["personid"])
aplx_dx_sel.count() 


apls_index_death_dates = (aplx_dx_sel.
                          join(death, "personid", "left"))

apls_index_death_dates.show(10, truncate= False)



apls_index_death_dates.where(apls_index_death_dates.death_date.isNotNull()).count()


# Cast the column to DateType if it's not already (important for correct date operations)
df = apls_index_death_dates.withColumn("death_date", F.col("death_date").cast("date"))

# Method 1: Get a DataFrame with the max date (alias for a cleaner name)
max_date_df = df.select(F.max("death_date").alias("max_date"))
max_date_df.show()



# Method 1: Get a DataFrame with the max date (alias for a cleaner name)
min_date_df = df.select(F.min("death_date").alias("min_date"))
min_date_df.show()


# Create dataset for sensitivity analyses


ADMIN_CENSOR_DATE = "2025-09-01"

# Sensitivity horizons
HORIZONS = {
    "sens_2y": 730,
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
    """
    Adds death_date, censor_date, event_flag, time_to_event_days
    censor_date = min(index_date + horizon_days, admin_censor_date)
    event_flag = 1 if death_date <= censor_date
    """
    admin_censor = F.to_date(F.lit(admin_censor_date_str))
    cohort_out = (
        cohort_df
        .join(death_df.select("personid", "death_date"), "personid", "left")
        .withColumn("death_date", F.to_date("death_date"))
        .withColumn("censor_date_h", F.date_add(F.col("index_date"), int(horizon_days)))
        .withColumn("admin_censor_date", admin_censor)
        .withColumn("censor_date", F.least(F.col("censor_date_h"), F.col("admin_censor_date")))
        .withColumn(
            "event_flag",
            F.when(F.col("death_date").isNotNull() & (F.col("death_date") <= F.col("censor_date")), F.lit(1)).otherwise(F.lit(0))
        )
        .withColumn(
            "time_to_event_days",
            F.when(F.col("event_flag") == 1, F.datediff(F.col("death_date"), F.col("index_date")))
             .otherwise(F.datediff(F.col("censor_date"), F.col("index_date")))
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

# 2-year dataset (no labs by default)
df_2y = build_analytic_dataset(
    label="sens_2y",
    horizon_days=HORIZONS["sens_2y"],
    apls_first_df=apls_first,
    anticoag_meds_df=anticoag_meds,
    person_idx_df=person_idx,
    death_df=death,
    comorb_flags_df=comorb_flags,
    comorb_count_df=comorb_count,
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
    comorb_count_df=comorb_count,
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
    comorb_count_df=comorb_count,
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
    comorb_count_df=comorb_count,
    antibody_flags_df=antibody_flags,
    labs_pivot_df=labs_pivot,
    include_labs=True
)
