# Import Databricks Lakeflow Spark Declarative Pipelines
from pyspark import pipelines as dp

# Import PySpark functions
from pyspark.sql import functions as F


# ==========================================================
# GOLD LAYER - CHURN SUMMARY
# ==========================================================

# Create Gold Materialized View
@dp.materialized_view(name="gold_churn_summary")
def gold_churn_summary():

    # Step 1: Read Silver tables
    subscribers = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans")

    # Step 2: Join subscribers with plan details
    df = subscribers.join(
        plans.select("plan_id", "plan_name", "plan_type"),
        on="plan_id",
        how="left"
    )

    # Step 3: Identify churned subscribers
    df = (
        df
        .withColumn(
            "is_churned",
            F.col("subscriber_status") == "CHURNED"
        )

        # Handle missing plan information
        .withColumn(
            "plan_name",
            F.coalesce(F.col("plan_name"), F.lit("Unknown"))
        )

        .withColumn(
            "plan_type",
            F.coalesce(F.col("plan_type"), F.lit("UNKNOWN"))
        )
    )

    # Step 4: Group data by region and plan
    result = (
        df
        .groupBy("region", "plan_type", "plan_name")
        .agg(

            # Total subscribers
            F.count("subscriber_id").alias("total_subscribers"),

            # Active subscribers
            F.sum(
                F.when(F.col("is_churned"), 0).otherwise(1)
            ).alias("active_subscribers"),

            # Churned subscribers
            F.sum(
                F.when(F.col("is_churned"), 1).otherwise(0)
            ).alias("churned_subscribers"),

            # Churn due to price
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "PRICE"), 1
                ).otherwise(0)
            ).alias("churned_by_price"),

            # Churn due to network quality
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "NETWORK_QUALITY"), 1
                ).otherwise(0)
            ).alias("churned_by_network"),

            # Churn due to competitor offers
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "COMPETITOR_OFFER"), 1
                ).otherwise(0)
            ).alias("churned_by_competitor"),

            # Churn due to poor service
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "POOR_SERVICE"), 1
                ).otherwise(0)
            ).alias("churned_by_service"),

            # Churn due to relocation
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "RELOCATION"), 1
                ).otherwise(0)
            ).alias("churned_by_relocation")
        )

        # Step 5: Calculate churn percentage
        .withColumn(
            "churn_rate_percentage",
            F.when(
                F.col("total_subscribers") > 0,
                F.round(
                    F.col("churned_subscribers") /
                    F.col("total_subscribers") * 100,
                    2
                )
            ).otherwise(0)
        )
    )

    # Step 6: Return final Gold dataset
    return result