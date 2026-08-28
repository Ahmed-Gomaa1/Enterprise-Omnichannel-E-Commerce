# Enterprise Omnichannel E-Commerce Data Lakehouse
### Technical Architecture Blueprint

| | |
|---|---|
| **Document Type** | Technical Architecture Specification |
| **Architecture Pattern** | Medallion (Bronze / Silver / Gold) |
| **Cloud Provider** | Microsoft Azure |
| **Target Audience** | SMB Engineering & Data Teams |
| **Estimated Monthly Cost** | ~$90–115 USD |

---

## 1. Problem Statement

SMB e-commerce operators run on two disconnected sources of truth:

- **Transactional data** in PostgreSQL — orders, customers, inventory, refunds — accurate, but structured for OLTP, not analysis.
- **Behavioral data** in the clickstream — what shoppers browse, abandon, and click before they ever place an order — high-volume, unstructured, and usually thrown away after a few days.

Without a unifying layer, these live in silos: finance reports from one system, marketing attribution from another (if at all), and nobody can answer the question that actually drives revenue — *"which browsing behavior converts, and which doesn't?"*

Enterprise data platforms solve this with lakehouse architectures, but they're typically built assuming enterprise budgets: always-on clusters, dedicated data engineering teams, six-figure annual infrastructure spend. **That assumption is the actual problem this document solves.** The architecture below delivers the same analytical capability — unified batch + streaming, tested transformations, star-schema BI — re-engineered around a serverless-only constraint set, at **~$90–115/month**.

---

## 2. Business Objectives

| Objective | How the Architecture Delivers It |
|---|---|
| Unify transactional + behavioral data | Single Medallion pipeline ingests both PostgreSQL and clickstream events into one Gold layer. |
| Real-time visibility into funnel health | Structured Streaming + Grafana surface cart-abandonment and traffic anomalies within minutes, not next-day. |
| Trustworthy BI, not "garbage in, garbage out" | 37 automated dbt tests gate every deployment — no untested model reaches Gold. |
| Predictable, near-zero infrastructure cost | Serverless-only compute policy; nothing bills while idle. |
| Auditable, reproducible pipelines | 100% of logic (dbt, PySpark, ADF) is version-controlled in GitHub with CI/CD enforcement. |

---

## 3. High-Level Architecture

```mermaid
flowchart TB
    classDef source fill:#e8eef7,stroke:#4a6fa5,stroke-width:1.5px,color:#1a1a2e
    classDef ingest fill:#fff4e6,stroke:#d68910,stroke-width:1.5px,color:#1a1a2e
    classDef bronze fill:#cd7f32,stroke:#8b5a2b,stroke-width:1.5px,color:#ffffff
    classDef silver fill:#b8b8b8,stroke:#7a7a7a,stroke-width:1.5px,color:#1a1a2e
    classDef gold fill:#ffd700,stroke:#b8860b,stroke-width:1.5px,color:#1a1a2e
    classDef serve fill:#e6f4ea,stroke:#2e7d32,stroke-width:1.5px,color:#1a1a2e
    classDef ctrl fill:#f3e8fd,stroke:#7b2cbf,stroke-width:1.5px,color:#1a1a2e

    subgraph L0[" SOURCE SYSTEMS "]
        direction LR
        PG[("Azure PostgreSQL")]
        EH[("Azure Event Hubs")]
    end

    subgraph L1[" INGESTION "]
        direction LR
        ADF["Azure Data Factory"]
        SS["Databricks Structured Streaming"]
    end

    subgraph L2[" AZURE DATA LAKE GEN2 — MEDALLION LAYERS "]
        direction LR
        BRONZE["Bronze"]
        SILVER["Silver"]
        GOLD["Gold"]
        BRONZE --> SILVER --> GOLD
    end

    subgraph L3[" SERVING "]
        direction LR
        DBSQL["Databricks SQL"]
        PBI["Power BI"]
        GRAF["Azure Managed Grafana"]
    end

    subgraph L4[" TRANSFORMATION ENGINE "]
        direction LR
        SPARK["PySpark<br/>Serverless Job Clusters"]
        DBT["dbt-core"]
    end

    subgraph L5[" GOVERNANCE & SECRETS "]
        direction LR
        UC["Unity Catalog<br/>Access Control + Lineage"]
        KV["Azure Key Vault<br/>Secrets Management"]
    end

    PG --> ADF --> BRONZE
    EH --> SS --> BRONZE
    SPARK -.transforms.-> SILVER
    DBT -.builds.-> GOLD
    GOLD --> DBSQL --> PBI
    GOLD --> GRAF
    UC -.governs.-> L2
    KV -.secures.-> ADF
    KV -.secures.-> SS

    class PG,EH source
    class ADF,SS ingest
    class BRONZE bronze
    class SILVER silver
    class GOLD gold
    class DBSQL,PBI,GRAF serve
    class SPARK,DBT ctrl
    class UC,KV ctrl
```

**Data flow, end to end:**

| Path | Route |
|---|---|
| Batch | PostgreSQL → ADF → Bronze → PySpark → Silver → dbt → Gold → Databricks SQL / Power BI |
| Streaming | Event Hubs → Structured Streaming → Bronze → PySpark → Silver → dbt → Gold → Azure Managed Grafana |

---

## 4. Technology Stack & Design Rationale

| Layer | Technology | Why It Was Chosen |
|---|---|---|
| **Relational DB** | Azure PostgreSQL (Flexible Server) | Managed PaaS with native CDC support; reliable system-of-record for transactional data. |
| **Message Broker** | Azure Event Hubs | Kafka-compatible, high-throughput ingestion built for clickstream-scale event volume. |
| **Batch Orchestrator** | Azure Data Factory | Visual pipeline authoring, native Azure connectivity, consumption-based pricing. |
| **Data Lake** | Azure Data Lake Gen2 | Hierarchical namespace for efficient directory operations; deep Databricks integration. |
| **Compute Engine** | Databricks (PySpark) | Single engine for both batch and streaming; Delta Lake gives ACID guarantees on the lake. |
| **Transformation** | dbt-core on Databricks | SQL-first modeling, built-in testing framework, version-controlled and auditable. |
| **Orchestration** | Databricks Workflows | Native scheduler with first-class Serverless support and GitHub integration. |
| **Governance** | Unity Catalog | Centralized access control, column-level lineage, audit logging across all layers. |
| **Secrets** | Azure Key Vault | Centralized credential storage; no secrets in code or config files. |
| **Visualization** | Databricks SQL + Grafana | Databricks SQL handles heavy batch BI; Grafana serves low-latency streaming metrics. |

---

## 5. Data Modeling: The Gold Layer Dimensional Strategy

Gold is where raw events become business-answerable questions. The layer follows a **Kimball-style star schema**, built with dbt-core and materialized as Delta tables in Unity Catalog — modeled as **Dimensions → Facts → Marts**, in that dependency order.

### 5.1 Modeling Layers

| Layer | Purpose | Models |
|---|---|---|
| **Dimensions** | Descriptive context — who, what, where, when | `dim_customers`, `dim_products`, `dim_date`, `dim_payment_methods`, `dim_channels`, `dim_utm_campaigns` |
| **Facts** | Transactional and behavioral metrics, at the lowest usable grain | `fact_orders`, `fact_order_items`, `fact_clickstream` |
| **Marts** | Pre-joined, pre-aggregated tables for dashboard-speed BI queries | `mart_daily_revenue`, `mart_customer_lifetime_value`, `mart_marketing_funnel` |

### 5.2 Entity-Relationship Model

```mermaid
erDiagram
    fact_orders }o--|| dim_customers : customer_id
    fact_orders }o--|| dim_date : date_key
    fact_orders }o--|| dim_channels : channel_id
    fact_orders }o--|| dim_payment_methods : payment_method_id
    fact_order_items }o--|| fact_orders : order_id
    fact_order_items }o--|| dim_products : product_id
    fact_clickstream }o--|| dim_customers : customer_id
    fact_clickstream }o--|| dim_date : date_key
    fact_clickstream }o--|| dim_channels : channel_id
    fact_clickstream }o--|| dim_utm_campaigns : campaign_id

    fact_orders {
        string order_id PK
        int customer_id FK
        int date_key FK
        string channel_id FK
        string payment_method_id FK
        decimal total_amount
    }
    fact_order_items {
        int item_id PK
        string order_id FK
        string product_id FK
        int quantity
        decimal line_item_subtotal
    }
    fact_clickstream {
        string event_id PK
        int customer_id FK
        int date_key FK
        string channel_id FK
        string campaign_id FK
        string event_type
    }
    dim_customers {
        int customer_id PK
        string loyalty_tier
        string signup_channel
    }
    dim_products {
        string product_id PK
        string category
        decimal unit_profit
    }
    dim_date {
        int date_key PK
        date date_day
        boolean is_weekend
    }
    dim_channels {
        string channel_id PK
        string channel_category
    }
    dim_payment_methods {
        string payment_method_id PK
        string payment_type
    }
    dim_utm_campaigns {
        string campaign_id PK
        string channel_type
    }
```


---

## 6. Cost Architecture: Engineering the $50/Month Model

The affordability of this platform isn't a pricing accident — it's an architectural constraint enforced at every layer.

### 6.1 No Idle Compute, Ever
All-purpose interactive clusters are explicitly excluded — they bill by the hour regardless of workload. Instead:
- **dbt & BI workloads** run on **Serverless SQL Warehouses**, spinning up in seconds and suspending automatically.
- **PySpark jobs** run on **ephemeral Job Clusters** with **10-minute auto-termination** — compute exists only for the duration of the job.

### 6.2 Pause What Isn't Working
**Azure PostgreSQL** auto-pauses outside ingestion windows, eliminating compute charges during idle hours — which, for a nightly-batch source, is most of the day.

### 6.3 Tier Storage to Access Pattern
| Layer | Storage Tier | Rationale |
|---|---|---|
| Bronze / Silver | Standard **LRS** | High write volume, low query frequency — redundancy isn't worth the premium. |
| Gold | Delta with `OPTIMIZE` + `ZORDER` | Query-optimized file layout minimizes scan costs on the BI-facing layer. |

### 6.4 Illustrative Cost Breakdown

| Component | Estimated Monthly Cost |
|---|---|
| Azure Data Lake Gen2 (Standard LRS, <500GB) | ~$10 |
| Azure PostgreSQL Flexible Server (Burstable, auto-pause) | ~$12 |
| Azure Event Hubs (Basic tier) | ~$11 |
| Azure Data Factory (pipeline runs, daily) | ~$3 |
| Databricks Serverless SQL + Job Clusters | ~$12 |
| Azure Managed Grafana (free tier where eligible) | ~$0–2 |
| **Total** | **~$90–115** |

> Actual costs scale with data volume and query concurrency — figures assume a low-to-mid traffic SMB storefront (roughly under 5M clickstream events/month).

**Net effect:** the platform pays only for compute *actively doing work* and storage *actually being queried* — the two levers that dominate cloud data-platform bills.

---

## 7. Data Ingestion Strategy

### 7.1 Batch Ingestion — PostgreSQL → Bronze
| Attribute | Detail |
|---|---|
| Tool | Azure Data Factory |
| Pattern | `ForEach` activity iterating a metadata-driven table list, fanning out into parallel `Copy Data` activities |
| Output Format | Parquet |
| Schedule | Daily at 02:00 AM (off-peak) |
| Failure Handling | ADF retry policy (3 attempts, exponential backoff) + alert via Azure Monitor on final failure |

### 7.2 Streaming Ingestion — Event Hubs → Bronze
| Attribute | Detail |
|---|---|
| Tool | Databricks Structured Streaming |
| Connector | Kafka protocol against Event Hubs |
| Trigger Mode | `availableNow=True` — efficient micro-batches instead of continuous polling |
| Deduplication | Watermarking + `dropDuplicates(event_id)` applied at Silver, not Bronze — Bronze stays a raw, replayable record |
| Checkpointing | Delta-native checkpoint location in ADLS for exactly-once semantics on restart |

> **Design note:** Deduplication is deliberately deferred to Silver so Bronze remains an untouched source of truth — if downstream logic changes, the entire history can be replayed without re-ingesting from source.

---

## 8. Governance, Security & Compliance

| Control | Implementation |
|---|---|
| **Access control** | Unity Catalog enforces table- and column-level permissions across Bronze/Silver/Gold. |
| **Secrets management** | All credentials (DB connection strings, API keys) stored in Azure Key Vault — never in code, notebooks, or `profiles.yml`. |
| **Data lineage** | Unity Catalog auto-tracks lineage from source table to Gold model to dashboard, supporting impact analysis and audits. |
| **PII handling** | Customer PII (email, address) is masked/hashed in Silver before Gold materialization; raw PII remains isolated in Bronze with restricted access. |
| **Network security** | PostgreSQL and Databricks workspace both deployed behind Azure Private Link / VNet integration, not public endpoints. |
| **Audit logging** | Unity Catalog audit logs capture every query, by whom, against which table — exportable to Azure Monitor. |

---

## 9. Observability & Monitoring

A pipeline that fails silently is worse than one that fails loudly. Monitoring is layered across the stack:

- **Pipeline health:** Databricks Workflows emits job success/failure events → routed to Azure Monitor → alerts via email/Teams on failure.
- **Data quality:** dbt test results are logged per run; a failed test blocks promotion to Gold and triggers a CI/CD pipeline failure notification.
- **Streaming lag:** Structured Streaming query progress (`processedRowsPerSecond`, batch duration) is monitored to detect consumer lag against Event Hubs.
- **Business-facing metrics:** Grafana dashboards track live funnel metrics (cart-adds, checkouts, abandonment rate) with threshold-based alerting for anomalies (e.g., checkout failures spiking).

---

## 10. CI/CD & DevOps

**Version control:** dbt models, PySpark notebooks, and ADF pipeline JSON all live in GitHub — the platform's entire logic is code-reviewable and diffable.

**Automated deployment** — a Databricks Workflow (`wf_dbt_cicd_pipeline`) runs on every merge to `main`:

```
1. Clone latest main branch from GitHub
2. Install dbt-core + dbt-databricks (pip)
3. Generate profiles.yml from Azure Key Vault / Databricks Secrets
4. Execute: dbt run
5. Execute: dbt test
```

**Quality gate:** the pipeline **hard-stops on any test failure** across the **37 automated dbt tests**. Bad data is blocked at the pipeline boundary — it never reaches Gold, and never reaches a dashboard.

**Environment strategy:** separate `dev` and `prod` catalogs in Unity Catalog, with PRs against `main` deploying only to `prod` after tests pass — `dev` is used for iterative model development against a sampled dataset.

---

## 11. Resilience & Disaster Recovery

| Risk | Mitigation |
|---|---|
| Source PostgreSQL failure | Managed PaaS with automated daily backups and point-in-time restore (35-day retention). |
| Streaming job failure mid-batch | Delta checkpointing ensures exactly-once, resumable processing — no data loss on restart. |
| Bad deployment reaching Gold | CI/CD quality gate + immutable Bronze allows full reprocessing from raw source if a Silver/Gold bug is found. |
| Accidental data deletion | Delta Lake time travel enables point-in-time table recovery without restoring from backup. |
| Region-level outage | ADLS Gen2 GRS upgrade path documented for Gold layer if business RPO/RTO tightens beyond current SMB tolerance. |

---

## 12. Scalability Roadmap

This architecture is intentionally right-sized for current SMB scale — but every component has a clear, low-friction upgrade path as the business grows:

| Trigger | Next Step |
|---|---|
| Clickstream volume > ~20M events/month | Move Event Hubs to Standard/Premium tier for higher throughput units. |
| Concurrent BI users increase | Scale Databricks SQL Serverless Warehouse size (still pay-per-use, no re-architecture). |
| Multi-region storefronts | Introduce ADLS Gen2 GRS + regional Event Hubs namespaces. |
| Need for sub-second personalization | Add a low-latency serving layer (e.g., Redis/Cosmos DB) fed from Gold aggregates. |
| Data science / ML use cases | Unity Catalog + Delta tables are already ML-ready — plug in MLflow on the same Databricks workspace with no data migration. |

---

## 13. Design Principles Summary

- **Serverless-first** — every compute layer scales to zero
- **Single processing engine** — PySpark unifies batch and streaming logic
- **Tested by default** — no model reaches production without passing dbt tests
- **Replayable Bronze** — raw data is never mutated, only appended
- **Cost aligned to usage** — storage tier and compute lifecycle match actual access patterns
- **Governed by default** — Unity Catalog and Key Vault enforce access control and secrets hygiene from day one
- **Grows without re-architecture** — every scaling trigger has a documented next step within the same stack