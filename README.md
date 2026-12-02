# Subscriber Usage & Churn Analytics

An end-to-end telecom data engineering capstone project built with **Databricks**, **PySpark**, **Lakeflow Spark Declarative Pipelines (SDP)**, the **Medallion Architecture**, and **Databricks AI/BI Dashboards**.

The project processes subscriber, plan, usage, and customer-support ticket data. It applies data-quality checks, separates valid and rejected records, creates analytics-ready Gold datasets, and presents subscriber churn, usage, revenue, and support insights in an interactive dashboard.

---

## Project Objectives

- Ingest telecom CSV source files into a Bronze layer.
- Clean, standardize, type-cast, and validate records in the Silver layer.
- Identify duplicate and invalid records and retain rejected records for data-quality review.
- Build business-focused Gold datasets for churn, usage, tickets, and churn drivers.
- Orchestrate the pipeline with a Databricks Job and scheduled trigger.
- Build an AI/BI dashboard using the Gold datasets.
- Validate the resulting datasets with SQL queries.

## Technology Stack

| Area | Technology |
|---|---|
| Cloud data platform | Databricks |
| Processing | Apache Spark / PySpark |
| Pipeline framework | Lakeflow Spark Declarative Pipelines (SDP) |
| Architecture | Medallion Architecture (Bronze, Silver, Gold) |
| Storage / tables | Delta tables managed by Databricks |
| Source format | CSV |
| Analytics | SQL |
| Visualization | Databricks AI/BI Dashboard |
| Orchestration | Databricks Jobs & scheduled trigger |
| Version control | Git / GitHub |

## Repository Structure

```text
Subscriber_Usage_Churn_Analytics_Capstone_Project/
│
├── Dashboard/
│   ├── Subscriber Usage & Churn Analytics_Dashboard_1 (2).jpg
│   ├── Subscriber Usage & Churn Analytics_Dashboard_2.jpg
│   └── Subscriber Usage & Churn Analytics_Dashboard_3.jpg
│
├── Dataset/
│   ├── plans.csv
│   ├── subscribers.csv
│   ├── tickets.csv
│   └── usage.csv
│
├── Documentation/
│   └── Telecom_Subscriber_Churn_Project_Documentation.docx.pdf
│
├── Images/
│   ├── Pipeline_Graph.png
│   ├── Soluation_architecture.png
│   ├── Subscribers_Catelog_telecom_schema_volume_landing_csv.png
│   ├── Subscriber_Catalog_Organization_1.png
│   ├── Subscriber_Usage_Churn_Analytics .png
│   ├── Subscribes_Catalog_Organization_2.png
│   └── Subscribes_Catalog_Organization_Flowa_3.png
│
├── Pipeline/
│
├── source_code/
│   ├── telecom_bronze.py
│   ├── telecom_silver.py
│   ├── telecom_silver_plans.py
│   ├── telecom_silver_subscribers.py
│   ├── telecom_silver_usage.py
│   ├── telecom_silver_tickets.py
│   ├── telecom_gold_churn.py
│   ├── telecom_gold_usage.py
│   ├── telecom_gold_tickets.py
│   └── telecom_gold_drivers.py
│
├── SQL_validation/
│   └── SQL_Validation.dbquery.ipynb
│
├── README.md
└── architecture.md
```

> The `Pipeline/` directory is present in the supplied project folder. The exported source files and screenshots are included; the Databricks workspace pipeline configuration itself is managed in the workspace.

## Data Sources

The project uses four CSV datasets:

| File | Description |
|---|---|
| `plans.csv` | Telecom plan details |
| `subscribers.csv` | Subscriber profile, region, plan, status, and churn information |
| `usage.csv` | Subscriber usage and billing information |
| `tickets.csv` | Customer-support ticket information |

The Bronze ingestion code reads CSV files from this Databricks Volume path:

```text
/Volumes/telecom/telecom_schema/landing/
```

The source path is configured in `source_code/telecom_bronze.py`. Update it if you deploy the project into a different catalog, schema, or Volume location.

## Medallion Data Pipeline

### 1. Bronze — Raw Ingestion

The Bronze layer ingests the four CSV files using Spark Auto Loader (`cloudFiles`) and creates:

- `bronze_plans`
- `bronze_subscribers`
- `bronze_usage`
- `bronze_tickets`

The ingestion code adds metadata columns for the ingestion timestamp and source file path.

### 2. Silver — Cleaning and Validation

The Silver layer applies reusable helper functions from `telecom_silver.py` and dataset-specific validation logic.

Main data-quality operations include:

- Trimming and standardizing text fields.
- Converting date, timestamp, and numeric fields safely.
- Detecting duplicate business keys.
- Validating required fields and accepted values.
- Checking numeric ranges and date validity.
- Adding validation status, rejection reasons, and rejection metadata.
- Separating valid records from rejected records.

Validated and curated Silver outputs include:

- `silver_plans`
- `silver_subscribers`
- `silver_usage`
- `silver_tickets`

The project also creates corresponding validated and rejected datasets for data-quality review.

### 3. Gold — Business Aggregations

The Gold layer creates four materialized views:

| Gold table | Purpose |
|---|---|
| `gold_churn_summary` | Subscriber counts, active/churned subscribers, churn rate, churn reasons, region and plan analysis |
| `gold_usage_summary` | Monthly usage, data, voice, SMS, dropped calls, revenue, and average revenue metrics |
| `gold_ticket_summary` | Ticket volumes, ticket status, priority, resolution time, month, region, and category |
| `gold_churn_drivers` | Subscriber churn metrics analyzed alongside usage/network indicators and support-ticket behaviour |

## Pipeline Orchestration

The Lakeflow Spark Declarative Pipeline is configured in Databricks and has been executed successfully.

A Databricks Job was also created:

- **Job:** `Subscriber_Usage_Churn_Analytics_Job`
- **Task:** `Run_Telecom_Pipeline`
- **Task type:** Pipeline
- **Execution result:** Succeeded
- **Schedule:** A scheduled trigger was configured in the Databricks workspace.

Check the Job's schedule, timezone, and next run time in your workspace before relying on recurring production runs.

## AI/BI Dashboard

The Databricks AI/BI Dashboard uses the four Gold datasets and is organized into three analytical pages:

### Page 1 — Churn Overview
- Total subscribers
- Churned subscribers
- Churn rate
- Active subscribers
- Churn analysis by region and plan
- Churn reasons and subscriber distribution by plan

### Page 2 — Usage and Revenue
- Subscriber-months
- Average revenue per subscriber (ARPU)
- Total data consumption
- Dropped calls
- Monthly revenue trend
- Usage and revenue comparisons by plan and region

### Page 3 — Support and Churn Drivers
- Total support tickets
- Average resolution hours
- Escalated tickets
- Ticket-category and regional analysis
- Churn rate by ticket band and network band

Dashboard screenshots are available in the `Dashboard/` folder.

## Validation Results

The supplied SQL validation notebook checks Silver valid/rejected record counts and aggregates from all four Gold datasets.

The completed pipeline was validated against these project results:

| Metric | Validated result |
|---|---:|
| Valid subscribers | 857 |
| Active subscribers | 705 |
| Churned subscribers | 152 |
| Overall churn rate | 17.74% |
| Valid usage records / subscriber-month rows | 4,693 |
| Total revenue | 2,695,923.73 |
| Total data usage | 271,904.86 GB |
| Total dropped calls | 12,155 |
| Total support tickets | 1,239 |

These figures are project validation outputs, not live or continuously refreshed business figures. Run the SQL validation notebook again after changing the source data or pipeline logic.

## How to Explore or Reproduce the Project

1. Create or select a Databricks catalog and schema.
2. Upload the four CSV files into a Volume and make sure the landing path matches `SOURCE_PATH` in `telecom_bronze.py`.
3. Add the Python files from `source_code/` to a Databricks workspace folder used by your Lakeflow SDP pipeline.
4. Configure the pipeline's catalog and target schema consistently with the table references used by the project.
5. Run the pipeline and verify the Bronze, Silver, and Gold outputs.
6. Open `SQL_validation/SQL_Validation.dbquery.ipynb` in Databricks SQL and execute its validation statements in the appropriate SQL environment. If the exported `.dbquery.ipynb` format is not accepted by your workspace, copy the SQL statements into a SQL query.
7. Create or open the Databricks Job and configure its Pipeline task to point to the existing pipeline.
8. Review the scheduled trigger, timezone, and next run time.
9. Open the AI/BI Dashboard and confirm that its datasets point to the four Gold tables.

> Databricks permissions, compute configuration, catalog/schema names, Volume paths, and workspace-specific pipeline settings may need to be configured for a new environment.

## Key Learning Outcomes

- Building a multi-layer data pipeline with Medallion Architecture.
- Ingesting CSV data with Spark Auto Loader.
- Developing transformations using PySpark.
- Implementing reusable data-quality validation logic.
- Separating valid and rejected records for quality monitoring.
- Creating Gold materialized views for business analytics.
- Validating pipeline outputs using SQL.
- Orchestrating pipeline execution with Databricks Jobs.
- Building an interactive Databricks AI/BI Dashboard.

## Project Notes

- Churn-driver comparisons show associations in the data; they do not, by themselves, prove causation.
- Records with missing related dimension information may be represented using fallback labels such as `Unknown` or `UNKNOWN` in Gold aggregations, as implemented in the transformation code.
- Do not commit credentials, access tokens, or other secrets to this repository.

---

**Project:** Subscriber Usage & Churn Analytics  
**Platform:** Databricks  
**Architecture:** Medallion (Bronze → Silver → Gold)
