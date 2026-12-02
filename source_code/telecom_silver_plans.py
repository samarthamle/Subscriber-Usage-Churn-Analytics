from pyspark import pipelines as dp
from pyspark.sql import functions as F

from telecom_silver import (
    clean_text,
    to_number_safe,
    add_duplicate_rule,
    add_validation,
    add_rejection_metadata
)


# --------------------------------------------------
# 1. VALIDATED PLANS
# --------------------------------------------------

@dp.materialized_view(name="silver_plans_validated")
def silver_plans_validated():

    df = spark.read.table("bronze_plans")

    # Clean text columns
    df = clean_text(
        df,
        ["plan_id", "plan_name", "plan_type"]
    )

    # Standardize text
    df = (
        df
        .withColumn("plan_name", F.initcap("plan_name"))
        .withColumn("plan_type", F.upper("plan_type"))
    )

    # Convert numeric columns
    df = to_number_safe(df, "monthly_fee", "DOUBLE")
    df = to_number_safe(df, "data_limit_gb", "DOUBLE")
    df = to_number_safe(df, "voice_limit_minutes", "INT")
    df = to_number_safe(df, "contract_months", "INT")

    # Detect duplicate plan IDs
    df = add_duplicate_rule(df, "plan_id")

    # Validation rules
    rules = [
        (
            F.col("plan_id").isNotNull() &
            (F.col("plan_id") != ""),
            "MISSING_PLAN_ID"
        ),
        (
            F.col("plan_name").isNotNull() &
            (F.col("plan_name") != ""),
            "MISSING_PLAN_NAME"
        ),
        (
            F.col("plan_type").isin("PREPAID", "POSTPAID"),
            "INVALID_PLAN_TYPE"
        ),
        (
            F.col("monthly_fee").isNotNull() &
            (F.col("monthly_fee") > 0),
            "INVALID_MONTHLY_FEE"
        ),
        (
            F.col("data_limit_gb").isNotNull() &
            (F.col("data_limit_gb") > 0),
            "INVALID_DATA_LIMIT"
        ),
        (
            F.col("voice_limit_minutes").isNotNull() &
            (F.col("voice_limit_minutes") >= 0),
            "INVALID_VOICE_LIMIT"
        ),
        (
            F.col("contract_months").isNotNull() &
            (F.col("contract_months") >= 0),
            "INVALID_CONTRACT_MONTHS"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_PLAN_ID"
        )
    ]

    df = add_validation(df, rules)

    return df


# --------------------------------------------------
# 2. VALID PLANS
# --------------------------------------------------

@dp.materialized_view(name="silver_plans")
def silver_plans():

    df = spark.read.table("silver_plans_validated")

    return (
        df
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )


# --------------------------------------------------
# 3. REJECTED PLANS
# --------------------------------------------------

@dp.materialized_view(name="silver_plans_rejected")
def silver_plans_rejected():

    df = spark.read.table("silver_plans_validated")

    df = df.filter(
        F.col("record_status") == "REJECTED"
    )

    return add_rejection_metadata(df)