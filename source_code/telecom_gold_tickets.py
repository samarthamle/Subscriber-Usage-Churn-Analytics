# Import Databricks Lakeflow Pipelines
from pyspark import pipelines as dp

# Import PySpark functions
from pyspark.sql import functions as F


# ==========================================================
# GOLD LAYER - TICKET SUMMARY
# ==========================================================

@dp.materialized_view(name="gold_ticket_summary")
def gold_ticket_summary():

    # Step 1: Read Silver tables
    tickets = spark.read.table("silver_tickets")
    subscribers = spark.read.table("silver_subscribers")

    # Step 2: Join tickets with subscriber information
    df = tickets.join(
        subscribers.select("subscriber_id", "region"),
        on="subscriber_id",
        how="left"
    )

    # Step 3: Create ticket month and handle missing regions
    df = (
        df
        .withColumn(
            "created_month",
            F.trunc("created_date", "month")
        )
        .withColumn(
            "region",
            F.coalesce(F.col("region"), F.lit("Unknown"))
        )
    )

    # Step 4: Store ticket status
    status = F.col("ticket_status")

    # Step 5: Calculate ticket metrics
    result = (
        df
        .groupBy("created_month", "region", "category")
        .agg(

            # Total tickets
            F.count("ticket_id").alias("total_tickets"),

            # Unique subscribers who raised tickets
            F.countDistinct("subscriber_id").alias(
                "subscribers_with_tickets"
            ),

            # Resolved tickets
            F.sum(
                F.when(status == "RESOLVED", 1).otherwise(0)
            ).alias("resolved_tickets"),

            # Open tickets
            F.sum(
                F.when(status == "OPEN", 1).otherwise(0)
            ).alias("open_tickets"),

            # Escalated tickets
            F.sum(
                F.when(status == "ESCALATED", 1).otherwise(0)
            ).alias("escalated_tickets"),

            # High-priority tickets
            F.sum(
                F.when(
                    F.col("priority") == "HIGH", 1
                ).otherwise(0)
            ).alias("high_priority_tickets"),

            # Total resolution hours
            F.round(
                F.sum("resolution_hours"), 2
            ).alias("total_resolution_hours")
        )

        # Step 6: Calculate average resolution time
        .withColumn(
            "avg_resolution_hours",
            F.when(
                F.col("resolved_tickets") > 0,
                F.round(
                    F.col("total_resolution_hours") /
                    F.col("resolved_tickets"), 2
                )
            ).otherwise(0)
        )
    )

    # Step 7: Return final Gold dataset
    return result