# Import Databricks Lakeflow Spark Declarative Pipelines
from pyspark import pipelines as dp

# Import PySpark functions
from pyspark.sql import functions as F

# Import reusable helper functions from telecom_silver.py
from telecom_silver import (
    clean_text,
    to_date_safe,
    to_number_safe,
    add_duplicate_rule,
    add_validation,
    add_rejection_metadata
)


# ==================================================
# 1. VALIDATED TICKETS
# ==================================================

@dp.materialized_view(name="silver_tickets_validated")
def silver_tickets_validated():

    # Read ticket records from the Bronze layer
    df = spark.read.table("bronze_tickets")

    # Remove unnecessary spaces from text columns
    df = clean_text(
        df,
        [
            "ticket_id",
            "subscriber_id",
            "category",
            "priority",
            "ticket_status"
        ]
    )

    # Standardize text values to uppercase
    df = (
        df
        .withColumn("category", F.upper("category"))
        .withColumn("priority", F.upper("priority"))
        .withColumn("ticket_status", F.upper("ticket_status"))
    )

    # Convert created_date into a proper date
    # Invalid date values will become NULL
    df = to_date_safe(
        df,
        "created_date",
        "yyyy-MM-dd"
    )

    # Convert resolution_hours into a numeric value
    # Invalid numeric values will become NULL
    df = to_number_safe(
        df,
        "resolution_hours",
        "DOUBLE"
    )

    # Identify duplicate ticket IDs
    df = add_duplicate_rule(
        df,
        "ticket_id"
    )

    # Define data quality validation rules
    rules = [

        # Ticket ID must not be missing
        (
            F.col("ticket_id").isNotNull() &
            (F.col("ticket_id") != ""),
            "MISSING_TICKET_ID"
        ),

        # Subscriber ID must not be missing
        (
            F.col("subscriber_id").isNotNull() &
            (F.col("subscriber_id") != ""),
            "MISSING_SUBSCRIBER_ID"
        ),

        # Created date must be valid and not in the future
        (
            F.col("created_date").isNotNull() &
            (F.col("created_date") <= F.current_date()),
            "INVALID_CREATED_DATE"
        ),

        # Category must belong to the approved categories
        (
            F.col("category").isin(
                "BILLING",
                "NETWORK",
                "DEVICE",
                "PLAN_CHANGE",
                "OTHER"
            ),
            "INVALID_TICKET_CATEGORY"
        ),

        # Priority must be LOW, MEDIUM or HIGH
        (
            F.col("priority").isin(
                "LOW",
                "MEDIUM",
                "HIGH"
            ),
            "INVALID_TICKET_PRIORITY"
        ),

        # Ticket status must be OPEN, RESOLVED or ESCALATED
        (
            F.col("ticket_status").isin(
                "OPEN",
                "RESOLVED",
                "ESCALATED"
            ),
            "INVALID_TICKET_STATUS"
        ),

        # Resolved tickets require non-negative resolution hours.
        # Open and escalated tickets must have NULL resolution hours.
        (
            (
                (F.col("ticket_status") == "RESOLVED") &
                F.col("resolution_hours").isNotNull() &
                (F.col("resolution_hours") >= 0)
            )
            |
            (
                F.col("ticket_status").isin("OPEN", "ESCALATED") &
                F.col("resolution_hours").isNull()
            ),
            "TICKET_STATUS_MISMATCH"
        ),

        # Ticket ID must be unique
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_TICKET_ID"
        )
    ]

    # Apply all validation rules
    # Records receive VALID or REJECTED status
    df = add_validation(df, rules)

    return df


# ==================================================
# 2. VALID TICKETS
# ==================================================

@dp.materialized_view(name="silver_tickets")
def silver_tickets():

    # Read the validated tickets
    df = spark.read.table("silver_tickets_validated")

    # Keep only records that passed all validations
    # Remove temporary validation columns
    return (
        df
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )


# ==================================================
# 3. REJECTED TICKETS
# ==================================================

@dp.materialized_view(name="silver_tickets_rejected")
def silver_tickets_rejected():

    # Read the validated tickets
    df = spark.read.table("silver_tickets_validated")

    # Keep only records that failed validation
    df = df.filter(
        F.col("record_status") == "REJECTED"
    )

    # Add the timestamp when records are rejected
    return add_rejection_metadata(df)