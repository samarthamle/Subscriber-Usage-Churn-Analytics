# Architecture — Subscriber Usage & Churn Analytics

## 1. Architecture Overview

This project implements a Databricks-based telecom analytics pipeline using the Medallion Architecture. Four source CSV datasets are ingested into Bronze, validated and cleaned in Silver, and aggregated into business-ready Gold materialized views. The Gold outputs power a Databricks AI/BI Dashboard.

```mermaid
flowchart TD
    A["plans.csv"] --> V["Databricks Volume<br/>/Volumes/telecom/telecom_schema/landing/"]
    B["subscribers.csv"] --> V
    C["usage.csv"] --> V
    D["tickets.csv"] --> V

    V --> E["Lakeflow Spark Declarative Pipeline<br/>Spark Auto Loader (cloudFiles)"]

    E --> F1["Bronze: bronze_plans"]
    E --> F2["Bronze: bronze_subscribers"]
    E --> F3["Bronze: bronze_usage"]
    E --> F4["Bronze: bronze_tickets"]

    F1 --> S["Silver transformations<br/>clean • standardize • cast • validate • deduplicate"]
    F2 --> S
    F3 --> S
    F4 --> S

    S --> S1["Silver: silver_plans<br/>+ validated / rejected"]
    S --> S2["Silver: silver_subscribers<br/>+ validated / rejected"]
    S --> S3["Silver: silver_usage<br/>+ validated / rejected"]
    S --> S4["Silver: silver_tickets<br/>+ validated / rejected"]

    S1 --> G1["Gold: gold_churn_summary"]
    S2 --> G1
    S1 --> G2["Gold: gold_usage_summary"]
    S2 --> G2
    S3 --> G2
    S1 --> G3["Gold: gold_ticket_summary"]
    S2 --> G3
    S4 --> G3
    S1 --> G4["Gold: gold_churn_drivers"]
    S2 --> G4
    S3 --> G4
    S4 --> G4

    G1 --> H["Databricks AI/BI Dashboard"]
    G2 --> H
    G3 --> H
    G4 --> H

    J["Databricks Job<br/>Subscriber_Usage_Churn_Analytics_Job"] --> E
    K["Scheduled trigger"] --> J
```

## 2. Source and Landing Layer

The project uses four CSV files:

| Source file | Subject area |
|---|---|
| `plans.csv` | Plan attributes, plan type, limits, and fees |
| `subscribers.csv` | Subscriber details, region, plan assignment, status, and churn reason |
| `usage.csv` | Monthly data, voice, SMS, dropped-call, and billing metrics |
| `tickets.csv` | Support-ticket category, priority, status, dates, and resolution information |

The source code reads the files from:

```text
/Volumes/telecom/telecom_schema/landing/
```

This path is set by `SOURCE_PATH` in `source_code/telecom_bronze.py`.

## 3. Bronze Layer — Ingestion

**Implementation:** `source_code/telecom_bronze.py`

Spark Auto Loader is configured with:

- `spark.readStream`
- `format("cloudFiles")`
- `cloudFiles.format = csv`
- CSV header support
- File filtering with `pathGlobFilter`

Four Bronze streaming tables are declared:

| Bronze table | Input |
|---|---|
| `bronze_plans` | `plans.csv` |
| `bronze_subscribers` | `subscribers.csv` |
| `bronze_usage` | `usage.csv` |
| `bronze_tickets` | `tickets.csv` |

The ingestion helper adds:

- `ingestion_timestamp`
- `source_file_name`

The Bronze layer preserves the ingested source values with ingestion metadata for downstream processing.

## 4. Silver Layer — Data Quality and Standardization

**Implementation files:**

- `telecom_silver.py`
- `telecom_silver_plans.py`
- `telecom_silver_subscribers.py`
- `telecom_silver_usage.py`
- `telecom_silver_tickets.py`

The shared helper module contains reusable functions for:

- Trimming text columns.
- Safe date and timestamp conversion.
- Safe numeric casting.
- Applying validation rules and recording rejection reasons.
- Detecting duplicate keys with a Spark window.
- Adding rejection timestamps.

Dataset-specific Silver transformations standardize text values, convert columns to appropriate types, and validate required fields and business rules.

### Silver outputs

| Dataset | Curated valid table | Additional quality outputs |
|---|---|---|
| Plans | `silver_plans` | `silver_plans_validated`, `silver_plans_rejected` |
| Subscribers | `silver_subscribers` | `silver_subscribers_validated`, `silver_subscribers_rejected` |
| Usage | `silver_usage` | `silver_usage_validated`, `silver_usage_rejected` |
| Tickets | `silver_tickets` | `silver_tickets_validated`, `silver_tickets_rejected` |

The validated datasets carry data-quality information such as `record_status`, `validation_reason`, and duplicate counts. Rejected records are retained separately for review rather than being silently discarded.

## 5. Gold Layer — Analytics and Business Views

**Implementation files:**

- `telecom_gold_churn.py`
- `telecom_gold_usage.py`
- `telecom_gold_tickets.py`
- `telecom_gold_drivers.py`

Each file declares a Lakeflow SDP materialized view.

### 5.1 `gold_churn_summary`

Reads Silver subscriber and plan data. It summarizes subscriber counts by region, plan type, and plan name, including:

- Total subscribers
- Active subscribers
- Churned subscribers
- Churn rate percentage
- Churn reason counts, including price, network quality, competitor offers, poor service, and relocation

### 5.2 `gold_usage_summary`

Reads Silver usage, subscriber, and plan data. It aggregates usage by month, region, and plan type, including:

- Usage subscribers
- Total data used (GB)
- Total voice minutes
- Total SMS
- Total dropped calls
- Total revenue
- Average revenue per subscriber
- Average data usage per subscriber

### 5.3 `gold_ticket_summary`

Reads Silver tickets and subscriber data. It aggregates support activity by created month, region, and category, including:

- Total tickets
- Subscribers with tickets
- Resolved, open, and escalated tickets
- High-priority tickets
- Total and average resolution hours

### 5.4 `gold_churn_drivers`

Combines Silver subscriber, plan, usage, and ticket information to analyze churn alongside customer usage and support behaviour. It includes subscriber-level usage/support indicators and groups such as ticket bands and network bands, then aggregates churn metrics for analysis.

These are analytical relationships. The resulting metrics can reveal patterns, but they do not establish that a particular support or network factor caused churn.

## 6. Orchestration and Scheduling

The pipeline is managed in Databricks Lakeflow Spark Declarative Pipelines.

A Databricks Job named:

```text
Subscriber_Usage_Churn_Analytics_Job
```

contains a Pipeline task named:

```text
Run_Telecom_Pipeline
```

The Job was run successfully, and a scheduled trigger was configured in the Databricks workspace. The schedule's frequency, timezone, and next run time are workspace settings and should be checked in the Job configuration.

## 7. Reporting Layer

The Databricks AI/BI Dashboard uses the four Gold datasets:

- `telecom.default.gold_churn_summary`
- `telecom.default.gold_usage_summary`
- `telecom.default.gold_ticket_summary`
- `telecom.default.gold_churn_drivers`

The dashboard is organized into three pages:

1. **Churn Overview** — subscriber KPIs, churn rates, region/plan comparisons, and churn reasons.
2. **Usage and Revenue** — usage, revenue, ARPU, and dropped-call analysis.
3. **Support and Churn Drivers** — ticket KPIs, category and resolution analysis, and churn comparisons by ticket and network bands.

Dashboard screenshots are stored in the `Dashboard/` directory.

## 8. SQL Validation

The project includes `SQL_validation/SQL_Validation.dbquery.ipynb`, which contains queries to check:

- Valid Silver record counts.
- Rejected Silver record counts.
- Subscriber and churn totals.
- Gold usage and revenue totals.
- Gold ticket metrics.
- Gold churn-driver metrics.

The validated project outputs include 857 subscribers, 705 active subscribers, 152 churned subscribers, and an overall churn rate of 17.74%. The usage summary includes 4,693 usage rows and total revenue of 2,695,923.73; the ticket summary includes 1,239 tickets.

## 9. Architecture and Runtime Considerations

- Catalog: `telecom`
- Schema: `default`
- Landing Volume path: `/Volumes/telecom/telecom_schema/landing/`
- Pipeline framework: Lakeflow Spark Declarative Pipelines
- Processing language: PySpark
- Gold output type: materialized views

For another Databricks workspace, update the Volume path and confirm that the pipeline's catalog, target schema, permissions, and source-file availability match the environment. The repository contains exported transformation source files and project evidence; workspace-specific pipeline configuration and Job schedule settings remain managed in Databricks.
