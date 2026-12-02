from pyspark import pipelines as dp
from pyspark.sql import functions as F

from telecom_silver import (
    clean_text,
    to_date_safe,
    add_duplicate_rule,
    add_validation,
    add_rejection_metadata
)


# --------------------------------------------------
# 1. VALIDATED SUBSCRIBERS
# --------------------------------------------------

@dp.materialized_view(name="silver_subscribers_validated")
def silver_subscribers_validated():

    df = spark.read.table("bronze_subscribers")

    # Clean text columns
    df = clean_text(
        df,
        [
            "subscriber_id",
            "subscriber_name",
            "gender",
            "region",
            "plan_id",
            "subscriber_status",
            "churn_reason"
        ]
    )

    # Standardize text
    df = (
        df
        .withColumn("subscriber_name", F.initcap("subscriber_name"))
        .withColumn("region", F.initcap("region"))
        .withColumn("gender", F.upper("gender"))
        .withColumn("subscriber_status", F.upper("subscriber_status"))
        .withColumn("churn_reason", F.upper("churn_reason"))
    )

    # Convert dates
    df = to_date_safe(df, "activation_date", "yyyy-MM-dd")
    df = to_date_safe(df, "churn_date", "yyyy-MM-dd")

    # Detect duplicate subscriber IDs
    df = add_duplicate_rule(df, "subscriber_id")

    # Validation rules
    rules = [
        (
            F.col("subscriber_id").isNotNull() &
            (F.col("subscriber_id") != ""),
            "MISSING_SUBSCRIBER_ID"
        ),
        (
            F.col("subscriber_name").isNotNull() &
            (F.col("subscriber_name") != ""),
            "MISSING_SUBSCRIBER_NAME"
        ),
        (
            F.col("gender").isin("MALE", "FEMALE", "OTHER"),
            "INVALID_GENDER"
        ),
        (
            F.col("region").isNotNull() &
            (F.col("region") != ""),
            "MISSING_REGION"
        ),
        (
            F.col("plan_id").isNotNull() &
            (F.col("plan_id") != ""),
            "MISSING_PLAN_ID"
        ),
        (
            F.col("activation_date").isNotNull() &
            (F.col("activation_date") <= F.current_date()),
            "INVALID_ACTIVATION_DATE"
        ),
        (
            F.col("subscriber_status").isin("ACTIVE", "CHURNED"),
            "INVALID_SUBSCRIBER_STATUS"
        ),
        (
            (
                (F.col("subscriber_status") == "CHURNED") &
                F.col("churn_date").isNotNull() &
                (F.col("churn_date") >= F.col("activation_date"))
            )
            |
            (
                (F.col("subscriber_status") == "ACTIVE") &
                F.col("churn_date").isNull()
            ),
            "CHURN_STATUS_MISMATCH"
        ),
        (
            F.col("churn_reason").isNull() |
            F.col("churn_reason").isin(
                "PRICE",
                "NETWORK_QUALITY",
                "COMPETITOR_OFFER",
                "POOR_SERVICE",
                "RELOCATION"
            ),
            "INVALID_CHURN_REASON"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_SUBSCRIBER_ID"
        )
    ]

    df = add_validation(df, rules)

    return df


# --------------------------------------------------
# 2. VALID SUBSCRIBERS
# --------------------------------------------------

@dp.materialized_view(name="silver_subscribers")
def silver_subscribers():

    df = spark.read.table("silver_subscribers_validated")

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
# 3. REJECTED SUBSCRIBERS
# --------------------------------------------------

@dp.materialized_view(name="silver_subscribers_rejected")
def silver_subscribers_rejected():

    df = spark.read.table("silver_subscribers_validated")

    df = df.filter(
        F.col("record_status") == "REJECTED"
    )

    return add_rejection_metadata(df)