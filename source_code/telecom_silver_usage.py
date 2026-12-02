from pyspark import pipelines as dp
from pyspark.sql import functions as F

from telecom_silver import (
    clean_text,
    to_date_safe,
    to_number_safe,
    add_duplicate_rule,
    add_validation,
    add_rejection_metadata
)


# --------------------------------------------------
# 1. VALIDATED USAGE
# --------------------------------------------------

@dp.materialized_view(name="silver_usage_validated")
def silver_usage_validated():

    df = spark.read.table("bronze_usage")

    # Clean text columns
    df = clean_text(
        df,
        ["usage_id", "subscriber_id"]
    )

    # Convert date
    df = to_date_safe(
        df,
        "usage_month",
        "yyyy-MM-dd"
    )

    # Convert numeric columns
    df = to_number_safe(df, "data_used_gb", "DOUBLE")
    df = to_number_safe(df, "voice_minutes", "INT")
    df = to_number_safe(df, "sms_count", "INT")
    df = to_number_safe(df, "dropped_calls", "INT")
    df = to_number_safe(df, "bill_amount", "DOUBLE")

    # Detect duplicate usage IDs
    df = add_duplicate_rule(df, "usage_id")

    # Validation rules
    rules = [
        (
            F.col("usage_id").isNotNull() &
            (F.col("usage_id") != ""),
            "MISSING_USAGE_ID"
        ),
        (
            F.col("subscriber_id").isNotNull() &
            (F.col("subscriber_id") != ""),
            "MISSING_SUBSCRIBER_ID"
        ),
        (
            F.col("usage_month").isNotNull(),
            "INVALID_USAGE_MONTH"
        ),
        (
            F.col("data_used_gb").isNotNull() &
            (F.col("data_used_gb") >= 0),
            "INVALID_DATA_USED_GB"
        ),
        (
            F.col("voice_minutes").isNotNull() &
            (F.col("voice_minutes") >= 0),
            "INVALID_VOICE_MINUTES"
        ),
        (
            F.col("sms_count").isNotNull() &
            (F.col("sms_count") >= 0),
            "INVALID_SMS_COUNT"
        ),
        (
            F.col("dropped_calls").isNotNull() &
            (F.col("dropped_calls") >= 0),
            "INVALID_DROPPED_CALLS"
        ),
        (
            F.col("bill_amount").isNotNull() &
            (F.col("bill_amount") >= 0),
            "INVALID_BILL_AMOUNT"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_USAGE_ID"
        )
    ]

    df = add_validation(df, rules)

    return df


# --------------------------------------------------
# 2. VALID USAGE
# --------------------------------------------------

@dp.materialized_view(name="silver_usage")
def silver_usage():

    df = spark.read.table("silver_usage_validated")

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
# 3. REJECTED USAGE
# --------------------------------------------------

@dp.materialized_view(name="silver_usage_rejected")
def silver_usage_rejected():

    df = spark.read.table("silver_usage_validated")

    df = df.filter(
        F.col("record_status") == "REJECTED"
    )

    return add_rejection_metadata(df)