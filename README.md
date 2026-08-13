# SMB Data Lakehouse in a Box

**Enterprise-grade E-Commerce Data Lakehouse, zero infrastructure to manage, ~$50/month.**

A fully serverless, 100% cloud-native lakehouse on Azure that unifies transactional (PostgreSQL) and behavioral (clickstream) data into a single, tested, BI-ready source of truth — built and operated entirely from a laptop.

![alt text](image.png)

---

## 📋 Table of Contents

- [Why This Exists](#why-this-exists)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Data Model](#data-model)
- [Cost Breakdown](#cost-breakdown)
- [Repository Structure](#repository-structure)
- [Getting Started](#getting-started)
- [CI/CD](#cicd)
- [Data Quality](#data-quality)
- [Documentation](#documentation)
- [Roadmap](#roadmap)

---

## Why This Exists

SMBs generate the same kind of valuable data as enterprises — sales, inventory, clickstream — but can't justify enterprise data warehouse pricing, dedicated DevOps teams, or on-prem hardware. This project delivers the same analytical capability as a Fortune 500 lakehouse (unified batch + streaming, tested transformations, star-schema BI) re-engineered around a **serverless-only, PaaS-only** constraint set.

| Barrier | Enterprise Cost | This Project |
|---|---|---|
| Data warehouse | $1,000s/month | ~$50/month |
| Infrastructure team | Dedicated headcount | Zero — one engineer, one laptop |
| Hardware | CapEx + maintenance | None — fully managed PaaS |

---

## Architecture

**Medallion architecture** (Bronze → Silver → Gold) on Azure, unifying batch and streaming into one Gold layer.

```
PostgreSQL ──► Azure Data Factory ──┐
                                     ├──► Bronze ──► PySpark ──► Silver ──► dbt ──► Gold ──► Databricks SQL / Power BI
Event Hubs ──► Structured Streaming ┘                                              └──────► Azure Managed Grafana
```

| Layer | Role | Powered By |
|---|---|---|
| **Ingestion** | Captures raw data as it's created — batch and streaming | Azure Data Factory, Azure Event Hubs |
| **Processing** | Cleans, tests, and models data | Databricks PySpark, dbt-core |
| **Automation** | Runs the pipeline daily, zero human intervention | GitHub, Databricks Workflows |
| **Analytics** | Turns clean data into decisions | Databricks SQL, Power BI, Azure Managed Grafana |

Full diagrams and design rationale: [`docs/02_Technical_Architecture.md`](docs/02_Technical_Architecture.md)

---

## Tech Stack

| Layer | Technology |
|---|---|
| Relational DB | Azure PostgreSQL (Flexible Server) |
| Streaming | Azure Event Hubs (Kafka-compatible) |
| Batch orchestration | Azure Data Factory |
| Data lake | Azure Data Lake Gen2 |
| Compute | Databricks (PySpark), Serverless SQL Warehouses |
| Transformation | dbt-core (`dbt-databricks` v1.12.3) |
| Governance | Unity Catalog |
| Secrets | Azure Key Vault |
| BI / Monitoring | Databricks SQL, Azure Managed Grafana |
| CI/CD | GitHub + Databricks Workflows |

---

## Data Model

Gold layer follows a **Kimball-style star schema**, built in dbt and materialized as Delta tables in Unity Catalog: **Dimensions → Facts → Marts**.

| Layer | Models |
|---|---|
| **Dimensions** | `dim_customers`, `dim_products`, `dim_date`, `dim_payment_methods`, `dim_channels`, `dim_utm_campaigns` |
| **Facts** | `fact_orders`, `fact_order_items`, `fact_clickstream` |
| **Marts** | `mart_daily_revenue`, `mart_customer_lifetime_value`, `mart_marketing_funnel` |

Full column-level data dictionary and ERD: [`docs/03_dbt_Transformation_and_Lineage.md`](docs/03_dbt_Transformation_and_Lineage.md)

---

## Cost Breakdown

| Component | Technology | Est. Monthly Cost |
|---|---|---|
| Relational DB | Azure PostgreSQL | ~$12–15 |
| Streaming Ingestion | Azure Event Hubs | ~$10–11 |
| Data Orchestration | Azure Data Factory | ~$3 |
| Data Storage | Azure Data Lake Gen2 | ~$2–10 |
| Compute & Processing | Databricks Serverless | ~$10–12 |
| Real-Time BI | Azure Managed Grafana | ~$0–10 |
| **Total** | | **~$50/month** |

Achieved via: no idle compute (serverless SQL warehouses + ephemeral job clusters with auto-termination), auto-paused PostgreSQL outside ingestion windows, and storage tiering matched to access pattern.

---

## CI/CD

On every merge to `main`, `wf_dbt_cicd_pipeline` runs:

1. Clone latest `main` from GitHub
2. Install `dbt-core` + `dbt-databricks`
3. Generate `profiles.yml` from Azure Key Vault / Databricks Secrets
4. `dbt run`
5. `dbt test`

**Quality gate:** the pipeline hard-stops on any of the **37 automated dbt tests** failing. Bad data never reaches Gold or a dashboard. `dev` and `prod` catalogs are kept separate in Unity Catalog.

---

## Data Quality

- **37 automated dbt tests**: primary-key uniqueness/not-null, referential integrity (`relationships`) on every fact→dimension foreign key, and business-logic validation (`accepted_values`).
- **`-1` Unknown Customer pattern**: anonymous clickstream events are preserved (not dropped) via a synthetic `dim_customers` record, keeping 100% referential integrity without losing data.
- Full testing framework: [`docs/03_dbt_Transformation_and_Lineage.md`](docs/03_dbt_Transformation_and_Lineage.md#5-data-quality--testing-framework)

---

## Documentation

| Doc | Contents |
|---|---|
| [`docs/01_project_pitch.md`](docs/01_project_pitch.md) | Business case, cost breakdown, value proposition |
| [`docs/02_Technical_Architecture.md`](docs/02_Technical_Architecture.md) | Full architecture, ingestion/security/DR/scalability design |
| [`docs/03_dbt_Transformation_and_Lineage.md`](docs/03_dbt_Transformation_and_Lineage.md) | Gold layer modeling, column-level data dictionary, test framework |

---

## Roadmap

| Trigger | Next Step |
|---|---|
| Clickstream > ~20M events/month | Move Event Hubs to Standard/Premium tier |
| Concurrent BI users increase | Scale Databricks SQL Serverless Warehouse size |
| Multi-region storefronts | ADLS Gen2 GRS + regional Event Hubs namespaces |
| Sub-second personalization | Add Redis/Cosmos DB serving layer fed from Gold |
| ML use cases | Plug in MLflow on the same workspace — no data migration needed |

---

## Design Principles

- **Serverless-first** — every compute layer scales to zero
- **Single processing engine** — PySpark unifies batch and streaming
- **Tested by default** — no model reaches Gold without passing dbt tests
- **Replayable Bronze** — raw data is appended, never mutated
- **Governed by default** — Unity Catalog + Key Vault from day one

---
