# Import Databricks Lakeflow Pipelines
from pyspark import pipelines as dp

# Import PySpark functions
from pyspark.sql import functions as F


# ==========================================================
# GOLD LAYER - CHURN DRIVERS ANALYSIS
# ==========================================================

@dp.materialized_view(name="gold_churn_drivers")
def gold_churn_drivers():

    # Step 1: Read Silver tables
    subscribers = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans")
    usage = spark.read.table("silver_usage")
    tickets = spark.read.table("silver_tickets")

    # Step 2: Calculate average usage metrics per subscriber
    usage_per_subscriber = (
        usage
        .groupBy("subscriber_id")
        .agg(
            F.avg("dropped_calls").alias("avg_dropped_calls"),
            F.avg("bill_amount").alias("avg_monthly_bill")
        )
    )

    # Step 3: Calculate ticket metrics per subscriber
    tickets_per_subscriber = (
        tickets
        .groupBy("subscriber_id")
        .agg(
            F.count("ticket_id").alias("ticket_count"),

            # Count unresolved tickets
            F.sum(
                F.when(
                    F.col("ticket_status").isin("OPEN", "ESCALATED"),
                    1
                ).otherwise(0)
            ).alias("unresolved_tickets")
        )
    )

    # Step 4: Combine subscriber, plan, usage and ticket data
    df = (
        subscribers

        .join(
            plans.select("plan_id", "plan_type"),
            on="plan_id",
            how="left"
        )

        .join(
            usage_per_subscriber,
            on="subscriber_id",
            how="left"
        )

        .join(
            tickets_per_subscriber,
            on="subscriber_id",
            how="left"
        )
    )

    # Step 5: Replace missing ticket counts with zero
    df = (
        df
        .withColumn(
            "ticket_count",
            F.coalesce(F.col("ticket_count"), F.lit(0))
        )
        .withColumn(
            "unresolved_tickets",
            F.coalesce(F.col("unresolved_tickets"), F.lit(0))
        )
    )

    # Step 6: Create ticket behaviour groups
    df = df.withColumn(
        "ticket_band",
        F.when(
            F.col("ticket_count") == 0, "NO_TICKETS"
        )
        .when(
            F.col("ticket_count") <= 2, "1_TO_2_TICKETS"
        )
        .otherwise("3_OR_MORE_TICKETS")
    )

    # Step 7: Create network quality groups
    df = df.withColumn(
        "network_band",
        F.when(
            F.col("avg_dropped_calls").isNull(), "NO_USAGE"
        )
        .when(
            F.col("avg_dropped_calls") <= 2, "GOOD"
        )
        .when(
            F.col("avg_dropped_calls") <= 4, "FAIR"
        )
        .otherwise("POOR")
    )

    # Step 8: Identify churned subscribers
    df = (
        df
        .withColumn(
            "is_churned",
            F.col("subscriber_status") == "CHURNED"
        )
        .withColumn(
            "plan_type",
            F.coalesce(F.col("plan_type"), F.lit("UNKNOWN"))
        )
    )

    # Step 9: Group subscribers by plan, ticket and network bands
    result = (
        df
        .groupBy("plan_type", "ticket_band", "network_band")
        .agg(

            # Total subscribers
            F.count("subscriber_id").alias("total_subscribers"),

            # Churned subscribers
            F.sum(
                F.when(F.col("is_churned"), 1).otherwise(0)
            ).alias("churned_subscribers"),

            # Total unresolved tickets
            F.sum("unresolved_tickets").alias(
                "unresolved_tickets"
            ),

            # Average monthly bill
            F.round(
                F.avg("avg_monthly_bill"), 2
            ).alias("avg_monthly_bill")
        )

        # Step 10: Calculate churn rate percentage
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

    # Step 11: Return final Gold dataset
    return result