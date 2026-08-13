# dbt Data Transformation, Modeling & Lineage Specification
### Gold Layer Engineering Reference — E-Commerce Data Lakehouse

| | |
|---|---|
| **Document Type** | Technical Data Modeling Specification |
| **Scope** | Gold Layer (dbt-core on Databricks) |
| **Adapter** | dbt-databricks v1.12.3 |
| **Materialization** | Delta tables, Unity Catalog |
| **Automated Tests** | 37 |

---

## 1. Overview

This document is the engineering reference for everything that happens **after** data lands in Silver and **before** it reaches a dashboard. It specifies the transformation logic, dimensional modeling standards, full column-level data dictionary, and testing framework for the **Gold layer** — built entirely in **dbt-core** and materialized as **Delta tables in Databricks Unity Catalog**.

Where Document 1 answers *"how does data get here?"*, this document answers *"what does the data mean once it's here, and how do we know we can trust it?"*

---

## 2. Data Lineage Flow

Data passes through three transformation stages on its way to the presentation layer:

```mermaid
flowchart LR
    classDef silver fill:#b8b8b8,stroke:#7a7a7a,stroke-width:1.5px,color:#1a1a2e
    classDef staging fill:#fff4e6,stroke:#d68910,stroke-width:1.5px,color:#1a1a2e
    classDef dim fill:#dcebff,stroke:#3366cc,stroke-width:1.5px,color:#1a1a2e
    classDef fact fill:#ffd700,stroke:#b8860b,stroke-width:1.5px,color:#1a1a2e
    classDef mart fill:#d9f2d9,stroke:#2e7d32,stroke-width:1.5px,color:#1a1a2e

    SRC["Silver Layer<br/>silver.customers, silver.orders,<br/>silver.products, silver.payments,<br/>silver.clickstream_events"]:::silver
    STG["dbt Staging (implicit)<br/>SELECT + alias + cast"]:::staging

    subgraph GOLD[" GOLD LAYER "]
        direction TB
        DIMS["Dimensions<br/>dim_customers · dim_products · dim_date<br/>dim_payment_methods · dim_channels · dim_utm_campaigns"]:::dim
        FACTS["Facts<br/>fact_orders · fact_order_items · fact_clickstream"]:::fact
        MARTS["Marts<br/>mart_daily_revenue · mart_customer_lifetime_value<br/>mart_marketing_funnel"]:::mart
        DIMS --> FACTS --> MARTS
    end

    SRC --> STG --> GOLD
    MARTS --> BI["Power BI / Databricks SQL<br/>Direct Lake Mode"]
```

| Stage | Role |
|---|---|
| **Source (Silver)** | Cleaned, deduplicated, type-casted Delta tables — the trusted raw layer. |
| **Staging (implicit)** | Lightweight `SELECT` + aliasing + casting; no heavy logic lives here. |
| **Presentation (Gold)** | Dimensions → Facts → Marts, in that dependency order, culminating in BI-ready tables. |

---

## 3. Dimensional Modeling Strategy

The Gold layer follows a **Kimball-style star schema**: descriptive **dimensions** (who, what, where, when) joined to low-grain **facts** (what happened, how much), rolled up into pre-aggregated **marts** for dashboard performance.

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

### 3.1 Dimension Tables (Context)

All dimensions are materialized as **Delta tables**. String-based natural keys are converted to **surrogate keys (MD5 hashes)** to optimize join performance under Power BI / Direct Lake mode.

| Model | Grain | Source | Primary Key | Key Business Logic |
|---|---|---|---|---|
| `dim_customers` | 1 row / customer | `silver.customers` | `customer_id` | Includes an **"Unknown" (`-1`)** fallback record to absorb orphaned streaming events. |
| `dim_products` | 1 row / product | `silver.products` | `product_id` | Calculates `unit_profit = unit_price − cost_price`. |
| `dim_date` | 1 row / day | Generated spine | `date_key` (INT) | Generated via `EXPLODE(SEQUENCE())`. Covers 2024–2026. |
| `dim_payment_methods` | 1 row / method | `silver.payments` | `payment_method_id` (MD5) | Derives `payment_type` (Card / Wallet / Cash) via `CASE`. |
| `dim_channels` | 1 row / channel | `silver.orders` + `silver.clickstream` | `channel_id` (MD5) | Unifies batch order sources and streaming platforms into Digital vs. Physical. |
| `dim_utm_campaigns` | 1 row / campaign | `silver.clickstream_events` | `campaign_id` (MD5) | Derives `channel_type` (Paid / Organic / Email) from raw UTM mediums. |

### 3.2 Fact Tables (Metrics)

Facts are modeled at the **lowest usable grain** to maximize slice-and-dice flexibility in BI.

| Model | Grain | Foreign Keys | Key Measures |
|---|---|---|---|
| `fact_orders` | 1 row / order header | `customer_id`, `date_key`, `channel_id`, `payment_method_id` | `total_amount`, `subtotal_amount`, `discount_amount`, `tax_amount`, `shipping_cost` |
| `fact_order_items` | 1 row / line item | `order_id`, `product_id`, `date_key`, `channel_id` | `quantity`, `unit_price`, `item_discount`, `line_item_subtotal` |
| `fact_clickstream` | 1 row / event | `customer_id`, `date_key`, `channel_id`, `campaign_id` | `event_count` (always 1) |

> **Architectural note:** `fact_orders` and `fact_order_items` are deliberately separated to prevent order-level metrics (tax, shipping) from being duplicated across every line item in a multi-item order — a common source of double-counted revenue in poorly modeled star schemas.

### 3.3 Business Marts (Aggregations)

Marts are pre-joined, pre-aggregated tables built specifically to keep BI query latency low.

| Mart | Aggregates | Key Metrics |
|---|---|---|
| `mart_daily_revenue` | `fact_orders` by `dim_date` | Net Revenue, Total Discounts |
| `mart_customer_lifetime_value` | `fact_orders` by `dim_customers` | LTV, AOV, Recency |
| `mart_marketing_funnel` | `fact_clickstream` by `dim_date` + `event_type` | Top/Mid/Bottom funnel conversion rates |

---

## 4. Detailed Data Dictionary & Schema Reference

Full column-level schema for every table in the Gold layer.

### 4.1 Dimension Schemas

<details>
<summary><strong>dim_customers</strong></summary>

| Column | Type | Key | Description / Business Logic |
|---|---|---|---|
| `customer_id` | INT | PK | Unique primary key. Includes `-1` for Unknown/Anonymous users. |
| `full_name` | STRING | | Full concatenated name. |
| `first_name` | STRING | | Extracted first name. |
| `last_name` | STRING | | Extracted last name. |
| `email` | STRING | | Lowercased and trimmed. |
| `phone_number` | STRING | | Contact phone number. |
| `city` | STRING | | Customer's current city. |
| `country` | STRING | | Customer's country of residence. |
| `loyalty_tier` | STRING | | Segmentation tier (`BRONZE`, `SILVER`, `GOLD`, `PLATINUM`). |
| `signup_channel` | STRING | | Original acquisition source (e.g., Google Organic, Paid Social). |
| `customer_since` | TIMESTAMP | | Account creation date. |
| `profile_last_updated` | TIMESTAMP | | Timestamp of last profile modification (CDC). |

</details>

<details>
<summary><strong>dim_products</strong></summary>

| Column | Type | Key | Description / Business Logic |
|---|---|---|---|
| `product_id` | STRING | PK | Unique product identifier (e.g., `PROD-1001`). |
| `product_name` | STRING | | Display name. |
| `category` | STRING | | e.g., Electronics, Apparel. |
| `brand` | STRING | | Manufacturer or brand name. |
| `cost_price` | DECIMAL(10,2) | | Wholesale cost to the business. |
| `unit_price` | DECIMAL(10,2) | | Current retail selling price. |
| `unit_profit` | DECIMAL(10,2) | | Derived: `unit_price − cost_price`. |
| `stock_quantity` | INT | | Current available inventory units. |
| `product_created_at` | TIMESTAMP | | Date added to catalog. |
| `price_last_updated` | TIMESTAMP | | Timestamp of last price change. |

</details>

<details>
<summary><strong>dim_date</strong></summary>

| Column | Type | Key | Description / Business Logic |
|---|---|---|---|
| `date_key` | INT | PK | `YYYYMMDD` integer. Used for fast joins. |
| `date_day` | DATE | | Standard SQL date. |
| `year` | INT | | 4-digit year. |
| `quarter` | INT | | 1–4. |
| `month` | INT | | 1–12. |
| `day_of_month` | INT | | 1–31. |
| `month_name` | STRING | | e.g., January. |
| `day_name` | STRING | | e.g., Monday. |
| `day_of_week_num` | INT | | 1 = Sunday … 7 = Saturday. |
| `is_weekend` | BOOLEAN | | True if Saturday or Sunday. |

</details>

<details>
<summary><strong>dim_payment_methods</strong></summary>

| Column | Type | Key | Description / Business Logic |
|---|---|---|---|
| `payment_method_id` | STRING | PK | MD5 hash of the raw payment method string. |
| `payment_method` | STRING | | Raw name (e.g., Credit Card, Apple Pay). |
| `payment_type` | STRING | | Derived group: Card / Digital Wallet / Cash / Other. |
| `is_online` | BOOLEAN | | True for digital methods, False for Cash on Delivery. |

</details>

<details>
<summary><strong>dim_channels</strong></summary>

| Column | Type | Key | Description / Business Logic |
|---|---|---|---|
| `channel_id` | STRING | PK | MD5 hash of the channel name. |
| `channel_name` | STRING | | Specific channel (e.g., iOS App, Desktop Web). |
| `channel_category` | STRING | | Derived: Digital / Physical–Retail / Digital–Omnichannel Stream. |

</details>

<details>
<summary><strong>dim_utm_campaigns</strong></summary>

| Column | Type | Key | Description / Business Logic |
|---|---|---|---|
| `campaign_id` | STRING | PK | MD5 hash of `source + medium + campaign`. |
| `utm_source` | STRING | | Traffic source (e.g., google_ads, instagram). Defaults to `direct`. |
| `utm_medium` | STRING | | Marketing medium (e.g., cpc, social, email). Defaults to `none`. |
| `utm_campaign` | STRING | | Specific campaign name. Defaults to `none`. |
| `channel_type` | STRING | | Derived: Paid / Organic / Email–SMS / Social / Other. |

</details>

### 4.2 Fact Schemas

<details>
<summary><strong>fact_orders</strong></summary>

| Column | Type | Key | Description / Business Logic |
|---|---|---|---|
| `order_id` | STRING | PK | Unique order identifier. |
| `customer_id` | INT | FK | → `dim_customers`. |
| `date_key` | INT | FK | → `dim_date`. |
| `channel_id` | STRING | FK | → `dim_channels`. |
| `payment_method_id` | STRING | FK | → `dim_payment_methods`. |
| `order_status` | STRING | | Pending / Processing / Shipped / Delivered. |
| `shipping_city` | STRING | | Destination city. |
| `subtotal_amount` | DECIMAL(10,2) | | Sum of line items before discounts/tax. |
| `discount_amount` | DECIMAL(10,2) | | Total promotional discount applied. |
| `tax_amount` | DECIMAL(10,2) | | Calculated VAT/Tax (14%). |
| `shipping_cost` | DECIMAL(10,2) | | Delivery fee. |
| `total_amount` | DECIMAL(10,2) | | Final amount charged. |
| `payment_status` | STRING | | Completed / Authorized / Failed. |
| `payment_timestamp` | TIMESTAMP | | Exact time payment was processed. |
| `order_created_at` | TIMESTAMP | | Time the order was placed. |

</details>

<details>
<summary><strong>fact_order_items</strong></summary>

| Column | Type | Key | Description / Business Logic |
|---|---|---|---|
| `item_id` | INT | PK | Unique line-item identifier. |
| `order_id` | STRING | FK | → `fact_orders` (header). |
| `product_id` | STRING | FK | → `dim_products`. |
| `customer_id` | INT | FK | Denormalized for BI filtering. → `dim_customers`. |
| `date_key` | INT | FK | Denormalized. → `dim_date`. |
| `channel_id` | STRING | FK | Denormalized. → `dim_channels`. |
| `quantity` | INT | | Units purchased in this line. |
| `unit_price` | DECIMAL(10,2) | | Price per unit at time of purchase. |
| `item_discount` | DECIMAL(10,2) | | Discount applied to this line item. |
| `line_item_subtotal` | DECIMAL(10,2) | | `(unit_price − item_discount) × quantity`. |
| `order_status` | STRING | | Denormalized from header. |
| `shipping_city` | STRING | | Denormalized from header. |
| `order_total_amount` | DECIMAL(10,2) | | Denormalized header total, for context. |
| `order_created_at` | TIMESTAMP | | Denormalized from header. |

</details>

<details>
<summary><strong>fact_clickstream</strong></summary>

| Column | Type | Key | Description / Business Logic |
|---|---|---|---|
| `event_id` | STRING | PK | Unique event identifier. |
| `customer_id` | INT | FK | → `dim_customers`. Maps to `-1` if anonymous. |
| `product_id` | STRING | | Product viewed/interacted with (null for non-product events). |
| `session_id` | STRING | | User session identifier for funnel tracking. |
| `date_key` | INT | FK | → `dim_date`. |
| `channel_id` | STRING | FK | → `dim_channels` (derived from platform). |
| `campaign_id` | STRING | FK | → `dim_utm_campaigns`. |
| `event_type` | STRING | | Funnel stage: `page_view`, `search`, `add_to_cart`, `purchase`, etc. |
| `search_term` | STRING | | Populated if `event_type = 'search'`. |
| `country` | STRING | | Geo-location of user IP. |
| `event_timestamp` | TIMESTAMP | | Exact time the event occurred. |
| `event_count` | INT | | Always 1. Used for `SUM()` aggregations in BI. |

</details>

### 4.3 Mart Schemas

<details>
<summary><strong>mart_daily_revenue</strong></summary>

| Column | Type | Description / Business Logic |
|---|---|---|
| `date_day` | DATE | Calendar date. |
| `year` | INT | For YoY comparisons. |
| `month` | INT | For MoM comparisons. |
| `quarter` | INT | For QoQ comparisons. |
| `total_orders` | INT | Count of distinct orders. |
| `total_revenue` | DECIMAL(15,2) | Sum of `total_amount`. |
| `total_discounts` | DECIMAL(15,2) | Sum of `discount_amount`. |
| `total_shipping_cost` | DECIMAL(15,2) | Sum of `shipping_cost`. |
| `net_revenue` | DECIMAL(15,2) | Derived: `total_revenue − total_discounts`. |

</details>

<details>
<summary><strong>mart_customer_lifetime_value</strong></summary>

| Column | Type | Description / Business Logic |
|---|---|---|
| `customer_id` | INT | → `dim_customers`. |
| `full_name` | STRING | Customer display name. |
| `email` | STRING | Contact email. |
| `loyalty_tier` | STRING | Current segmentation tier. |
| `country` | STRING | Customer country. |
| `total_orders` | INT | Lifetime order count. |
| `lifetime_revenue` | DECIMAL(15,2) | Total historical spend. |
| `average_order_value` | DECIMAL(10,2) | Derived: `lifetime_revenue / total_orders`. |
| `first_order_date` | TIMESTAMP | Date of first purchase (acquisition). |
| `last_order_date` | TIMESTAMP | Date of most recent purchase (recency). |

</details>

<details>
<summary><strong>mart_marketing_funnel</strong></summary>

| Column | Type | Description / Business Logic |
|---|---|---|
| `date_day` | DATE | Calendar date. |
| `top_of_funnel_sessions` | INT | Distinct sessions with `page_view`. |
| `mid_funnel_sessions` | INT | Distinct sessions with `add_to_cart`. |
| `bottom_of_funnel_sessions` | INT | Distinct sessions with `purchase`. |
| `conversion_rate_pct` | DECIMAL(5,2) | Derived: `(bottom / top) × 100`. |

</details>

---

## 5. Data Quality & Testing Framework

Data integrity is enforced declaratively via `models/gold/_schema.yml`. **Every pipeline run executes 37 automated tests** — no model is promoted to Gold without passing all of them.

```mermaid
flowchart LR
    A["dbt run"] --> B["dbt test<br/>37 tests"]
    B --> C{All pass?}
    C -->|Yes| D["Gold tables published<br/>available to BI"]
    C -->|No| E["Pipeline halts<br/>CI/CD failure notification<br/>Gold NOT updated"]
    style D fill:#d9f2d9,stroke:#2e7d32,color:#1a1a2e
    style E fill:#fbdada,stroke:#c0392b,color:#1a1a2e
```

### 5.1 Test Categories

| Category | Test Type | Applied To |
|---|---|---|
| **Primary Key Validation** | `unique`, `not_null` | Every dimension and fact primary key. |
| **Referential Integrity** | `relationships` | Every foreign key in a fact table must resolve to its parent dimension. |
| **Business Logic Validation** | `accepted_values` | e.g., `dim_customers.loyalty_tier` restricted to `Bronze / Silver / Gold / Platinum`. |

### 5.2 Handling Orphaned Records — The "`-1`" Pattern

**Problem encountered:** during initial testing, **180 clickstream events** failed the `relationships` test because their `customer_id` had no match in `dim_customers` — a direct result of anonymous web traffic (users browsing without logging in).

**Resolution:**
1. A synthetic **"Unknown Customer"** record (`customer_id = -1`) was injected into `dim_customers`.
2. `fact_clickstream` was rebuilt to `LEFT JOIN` against `dim_customers`, defaulting unmatched rows to `-1` via `COALESCE`.

**Result:** 100% referential integrity is preserved **without dropping a single row** of streaming data — anonymous behavior remains fully queryable and attributable to the `-1` bucket rather than silently disappearing.

---

## 6. dbt Project Configuration

| Setting | Value |
|---|---|
| **Adapter** | `dbt-databricks` v1.12.3 |
| **Materialization strategy** | All Gold models materialized as `table`, using the `delta` file format — enables Unity Catalog governance and Photon engine query optimization. |
| **Concurrency** | 4 threads in parallel during CI/CD execution. |

---

## 7. Key Design Decisions — Summary

- **Facts split by grain** (`fact_orders` vs. `fact_order_items`) to prevent header-level metrics from being duplicated across line items.
- **Surrogate MD5 keys** on all string-natural-key dimensions, purpose-built for Direct Lake join performance.
- **Generated date spine** rather than a source-driven date table — guarantees no gaps and covers the full 2024–2026 analysis window regardless of source data completeness.
- **`-1` Unknown Customer pattern** — a deliberate, tested convention for preserving anonymous behavioral data without breaking referential integrity.
- **Test-gated promotion** — Gold is never updated with data that fails any of the 37 tests; failure stops the pipeline, not just logs a warning.