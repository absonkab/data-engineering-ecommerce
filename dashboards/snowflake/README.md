[← Retour au projet principal](../../README.md#snowflake-e-commerce-analytics-dashboard)

# Snowflake E-commerce Analytics Dashboard

## Overview

This project is an interactive analytics dashboard built with **Streamlit in Snowflake** to explore e-commerce activity and business performance.

It uses analytical datasets produced by the project's data engineering pipelines and transformed with dbt.

The dashboard provides insights into overall business activity, product performance, and user behavior through interactive visualizations and detailed analytical tables.

## Architecture

The dashboard consumes curated analytical datasets from the Snowflake data warehouse.

```text
Kafka → Spark Structured Streaming → Bronze / Silver / Gold
                                           |
                                           v
                                         Airflow
                                           |
                                           v
                                  Snowflake RAW
                                           |
                                           v
                                      dbt Models
                                           |
                                           v
                                  DBT_PIPELINE_MARTS
                                           |
                                           v
                                  Streamlit Dashboard
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Snowflake | Cloud data warehouse |
| dbt | Data transformation and testing |
| Streamlit | Interactive analytics dashboard |
| SQL | Analytical queries |
| Apache Airflow | Pipeline orchestration |
| Apache Spark | Distributed data processing |
| Apache Kafka | Event streaming |

## Dashboard Features

The dashboard contains three analytical sections.

### 1. Overview

Provides a high-level view of e-commerce activity.

**Key Performance Indicators:**
- Total Events
- Unique Users
- Total Views
- Add to Carts
- Total Purchases
- Total Revenue

**Visualizations:**
- Hourly Activity
- Revenue Evolution

![Overview Dashboard](screenshots/overview.png)
![Overview Dashboard](screenshots/hourly_activity.png)
![Overview Dashboard](screenshots/revenue_evolution.png)

### 2. Product Analytics

Analyzes product performance and revenue contribution.

**Visualizations:**
- Top 10 Products by Revenue
- Top 10 Products by Purchases
- Product Performance

The detailed product table includes views, add-to-carts, purchases, revenue, and revenue per purchase.

![Product Analytics](screenshots/product_analytics.png)

### 3. User Analytics

Provides insights into user activity and purchasing behavior.

**Visualizations:**
- Top 10 Users by Revenue
- Top 10 Users by Purchases
- User Performance

The detailed user table includes total events, products, views, add-to-carts, purchases, revenue, and revenue per purchase.

![User Analytics](screenshots/user_analytics.png)

## Data Sources

The dashboard uses three dbt analytical models:

| Snowflake Table | Description |
|---|---|
| `DBT_PIPELINE_MARTS.MART_HOURLY` | Hourly business metrics |
| `DBT_PIPELINE_MARTS.MART_PRODUCT` | Product-level metrics |
| `DBT_PIPELINE_MARTS.MART_USER` | User-level metrics |

All dashboard queries use the `DBT_PIPELINE_MARTS` schema, populated by the Snowflake data pipeline orchestrated with Airflow.

## Repository Structure

```text
dashboards/
└── snowflake/
    ├── README.md
    ├── streamlit_app.py
    ├── sql/
    │   ├── overview.sql
    │   ├── product_analytics.sql
    │   └── user_analytics.sql
    └── screenshots/
        ├── overview.png
        ├── product_analytics.png
        └── user_analytics.png
```

## Reproducibility

The SQL queries used by the dashboard are available in the `sql/` directory.

They can be executed independently in Snowflake Worksheets to reproduce the analytical results.

The analysis period can be modified through the `START_DATE` and `END_DATE` variables defined in each SQL file.

The Streamlit application source code is also included in this repository.

**Note:** Running the application requires an active Snowflake account with access to the relevant database, schemas, tables, and compute resources.

## Project Goals

This dashboard demonstrates the integration of modern data engineering and analytics technologies:

- Building analytical data models with dbt.
- Consuming curated data from Snowflake.
- Writing analytical SQL queries.
- Developing interactive business dashboards with Streamlit.
- Connecting data engineering pipelines to business intelligence use cases.

[← Retour au projet principal](../../README.md#snowflake-e-commerce-analytics-dashboard)