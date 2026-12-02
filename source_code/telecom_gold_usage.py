# Import Databricks Lakeflow Pipelines
from pyspark import pipelines as dp

# Import PySpark functions
from pyspark.sql import functions as F


# ==========================================================
# GOLD LAYER - USAGE SUMMARY
# ==========================================================

@dp.materialized_view(name="gold_usage_summary")
def gold_usage_summary():

    # Step 1: Read Silver tables
    usage = spark.read.table("silver_usage")
    subscribers = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans")

    # Step 2: Join usage with subscriber details
    df = (
        usage
        .join(
            subscribers.select(
                "subscriber_id", "region", "plan_id"
            ),
            on="subscriber_id",
            how="left"
        )

        # Join plan information
        .join(
            plans.select("plan_id", "plan_type"),
            on="plan_id",
            how="left"
        )
    )

    # Step 3: Handle missing information
    df = (
        df
        .withColumn(
            "region",
            F.coalesce(F.col("region"), F.lit("Unknown"))
        )
        .withColumn(
            "plan_type",
            F.coalesce(F.col("plan_type"), F.lit("UNKNOWN"))
        )
    )

    # Step 4: Group usage by month, region and plan
    result = (
        df
        .groupBy("usage_month", "region", "plan_type")
        .agg(

            # Count unique subscribers in each group
            F.countDistinct("subscriber_id").alias(
                "usage_subscribers"
            ),

            # Calculate total data consumption
            F.round(
                F.sum("data_used_gb"), 2
            ).alias("total_data_gb"),

            # Calculate total voice minutes
            F.sum("voice_minutes").alias(
                "total_voice_minutes"
            ),

            # Calculate total SMS
            F.sum("sms_count").alias("total_sms"),

            # Calculate total dropped calls
            F.sum("dropped_calls").alias(
                "total_dropped_calls"
            ),

            # Calculate total revenue
            F.round(
                F.sum("bill_amount"), 2
            ).alias("total_revenue")
        )

        # Step 5: Calculate average revenue per subscriber
        .withColumn(
            "avg_revenue_per_subscriber",
            F.when(
                F.col("usage_subscribers") > 0,
                F.round(
                    F.col("total_revenue") /
                    F.col("usage_subscribers"), 2
                )
            ).otherwise(0)
        )

        # Step 6: Calculate average data usage per subscriber
        .withColumn(
            "avg_data_gb_per_subscriber",
            F.when(
                F.col("usage_subscribers") > 0,
                F.round(
                    F.col("total_data_gb") /
                    F.col("usage_subscribers"), 2
                )
            ).otherwise(0)
        )
    )

    # Step 7: Return final Gold dataset
    return result