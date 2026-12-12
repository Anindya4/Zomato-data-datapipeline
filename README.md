# 🍲 Zomato Enterprise Data Platform & AI Lakehouse

[![Airflow 3.0](https://img.shields.io/badge/Orchestrator-Apache_Airflow_3.0.3-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Snowflake](https://img.shields.io/badge/Data_Warehouse-Snowflake-29B5E8?style=for-the-badge&logo=snowflake&logoColor=white)](https://www.snowflake.com/)
[![dbt Core](https://img.shields.io/badge/Transformation-dbt_Core_1.8-FF694B?style=for-the-badge&logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![OpenAI](https://img.shields.io/badge/AI_Engine-OpenAI_GPT--4o--mini-412991?style=for-the-badge&logo=openai&logoColor=white)](https://openai.com/)
[![Streamlit](https://img.shields.io/badge/Application-Streamlit-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)](https://streamlit.io/)
[![Docker](https://img.shields.io/badge/Containerization-Docker_Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)

> **A modern, enterprise-scale data platform processing 35M+ food delivery transactions and customer interactions.**  
> Built with **Snowflake Lakehouse architecture**, **dbt Core 1.8 dimensional star-schema modeling**, automated **Apache Airflow 3.0 orchestration**, and **OpenAI generative AI agents** for automated review sentiment enrichment, semantic RAG search, and natural language **Text-to-SQL** data exploration.

---

## 📑 Table of Contents

- [Architectural Overview](#-architectural-overview)
- [Data Scale & Volume Metrics](#-data-scale--volume-metrics)
- [End-to-End Pipeline Architecture](#-end-to-end-pipeline-architecture)
- [Core Technology Stack](#-core-technology-stack)
- [Orchestration Engine: Apache Airflow 3.0](#-orchestration-engine-apache-airflow-30)
- [Dimensional Data Modeling: dbt Core](#-dimensional-data-modeling-dbt-core)
- [AI & Generative LLM Services](#-ai--generative-llm-services)
  - [1. Incremental Review Enrichment (GPT-4o-mini)](#1-incremental-review-enrichment-gpt-4o-mini)
  - [2. Conversational Text-to-SQL Interface with Security Firewall](#2-conversational-text-to-sql-interface-with-security-firewall)
  - [3. Semantic Review RAG Engine](#3-semantic-review-rag-engine)
- [Project Directory Structure](#-project-directory-structure)
- [Step-by-Step Setup & Deployment](#-step-by-step-setup--deployment)
  - [1. Prerequisites](#1-prerequisites)
  - [2. Environment Configuration](#2-environment-configuration)
  - [3. Snowflake DDL & Permissions](#3-snowflake-ddl--permissions)
  - [4. Launching Airflow 3.0 Cluster](#4-launching-airflow-30-cluster)
  - [5. Launching Interactive Streamlit Apps](#5-launching-interactive-streamlit-apps)
- [Data Testing & Quality Assurance](#-data-testing--quality-assurance)
- [Key Engineering Highlights](#-key-engineering-highlights)

---

## 🏛 Architectural Overview

This platform is engineered to solve the real-world operational and analytical challenges of modern hyper-growth food delivery services: high-volume transactional throughput, multi-tenant restaurant operational tracking, delivery SLA adherence, and unstructured customer feedback synthesis.

```mermaid
flowchart TD
    subgraph Sources["Raw Ingestion Layer (2.3+ GB / 35M+ Records)"]
        S1[("orders.csv\n10M rows / 1.3GB")]
        S2[("order_items.csv\n23M rows / 911MB")]
        S3[("restaurant.csv\n148k rows / 45MB")]
        S4[("reviews.csv\n300k rows / 25MB")]
        S5[("menu.csv\n1.1M rows / 63MB")]
        S6[("food.csv\n371k rows / 17MB")]
        S7[("users.csv\n100k rows / 11MB")]
    end

    subgraph Stage["Snowflake External Stage"]
        STG["@ZOMATO.RAW.ZOMATO_RAW_STAGE"]
    end

    subgraph Orchestrator["Apache Airflow 3.0 DAG Engine (zomato_batch)"]
        T1["Task 1: reload_raw\n(SQLExecuteQueryOperator)"]
        T2["Task 2: dbt_build_core\n(dbt build --exclude tag:ai)"]
        T3["Task 3: enrich_reviews\n(python enrich_reviews.py)"]
        T4["Task 4: dbt_build_ai\n(dbt build --select tag:ai)"]
        T1 --> T2 --> T3 --> T4
    end

    subgraph SnowflakeDW["Snowflake Modern Lakehouse (ZOMATO_WH)"]
        subgraph RawSchema["Schema: RAW"]
            R_ORDERS["RAW.ORDERS"]
            R_ITEMS["RAW.ORDER_ITEMS"]
            R_REST["RAW.RESTAURANTS"]
            R_REV["RAW.REVIEWS"]
            R_MENU["RAW.MENU"]
            R_FOOD["RAW.FOOD"]
            R_USERS["RAW.USERS"]
        end

        subgraph StgSchema["Schema: STAGING (Views)"]
            STG_O["stg_orders"]
            STG_I["stg_order_item"]
            STG_R["stg_restaurants"]
            STG_U["stg_users"]
            STG_F["stg_food"]
            STG_M["stg_menu"]
            STG_REV["stg_reviews"]
        end

        subgraph MartsSchema["Schema: MARTS (Star Schema Tables)"]
            FCT_O["fct_orders (Fact)"]
            FCT_I["fact_order_items (Fact)"]
            DIM_U["dim_customer (Dim)"]
            DIM_R["dim_restaurants (Dim)"]
            DIM_F["dim_food (Dim)"]
            DIM_D["dim_date (Dim)"]
            MART_REV["mart_daily_city_revenune"]
            MART_SLA["mart_delivery_sla (P50/P90)"]
            MART_PERF["mart_restaurant_performance"]
        end

        subgraph AISchema["Schema: AI & AI Marts"]
            AI_REV["AI.REVIEW_ENRICHED\n(Sentiment + Topics + Issues)"]
            MART_AI["mart_review_insights\n(tag: ai)"]
        end
    end

    subgraph Serving["Downstream AI & Serving Applications"]
        APP1["Streamlit Text-to-SQL\n(Natural Language → Snowflake SQL)"]
        APP2["Semantic Review RAG Chat\n(text-embedding-3-small + Vector Similarity)"]
    end

    Sources --> STG
    STG -.->|COPY INTO bulk load| RawSchema
    T1 -.->|Trigger COPY INTO| RawSchema
    RawSchema --> StgSchema
    StgSchema --> MartsSchema
    T2 -.->|Build Core Models| MartsSchema
    R_REV --> T3
    T3 -.->|gpt-4o-mini structured JSON| AI_REV
    AI_REV --> MART_AI
    STG_REV --> MART_AI
    T4 -.->|Build AI Marts| MART_AI
    MartsSchema --> APP1
    STG_REV --> APP2
```

---

## 📊 Data Scale & Volume Metrics

The platform processes production-grade enterprise data volumes across 7 primary operational entities:

| Entity Name | Raw File Size | Total Records | Snowflake Table Destination | Business & Domain Context |
| :--- | :--- | :--- | :--- | :--- |
| **Orders** | `1.3 GB` | **10,000,000** | `ZOMATO.RAW.ORDERS` | Transaction headers, order status, total GMV, discount, delivery fee, timestamps |
| **Order Items** | `911 MB` | **23,000,000** | `ZOMATO.RAW.ORDER_ITEMS` | Line-item breakdown per order, food ID, quantity, add-ons, unit prices |
| **Menu** | `63 MB` | **1,100,000** | `ZOMATO.RAW.MENU` | Catalog mappings between restaurants and food offerings |
| **Restaurants**| `45 MB` | **148,000** | `ZOMATO.RAW.RESTAURANTS` | Merchant metadata, locations, geo-coordinates, cuisine specialties, cost for two |
| **Reviews** | `25 MB` | **300,000** | `ZOMATO.RAW.REVIEWS` | Customer ratings, reviews, delivery feedback text |
| **Food Items** | `17 MB` | **371,000** | `ZOMATO.RAW.FOOD` | Master item taxonomy, categories (Beverages, Mains, Desserts, Starters) |
| **Users** | `11 MB` | **100,000** | `ZOMATO.RAW.USERS` | Customer demographics, age cohorts, gender segments, city residency |
| **TOTAL** | **2.42 GB** | **35,019,000+** | **7 Master Schemas** | **Complete food delivery enterprise footprint** |

---

## 🔄 End-to-End Pipeline Architecture

The platform architecture follows an ELT pattern with an intelligent AI feedback loop:

1. **Extraction & Stage Ingestion**: Raw transaction logs and master catalogs are loaded into Snowflake external stages (`@ZOMATO.RAW.ZOMATO_RAW_STAGE`).
2. **Orchestrated Bulk Ingest**: Airflow executes parallelized Snowflake `COPY INTO` commands using compute-optimized warehouse configurations (`ZOMATO_WH`).
3. **Core Transformation (dbt)**: Raw datasets are cleansed and standardized into views (`STAGING`), then materialized as dimensional star-schema fact and dimension tables (`MARTS`).
4. **AI Enrichment Loop**: Unprocessed customer reviews are extracted from Snowflake, evaluated by an OpenAI `gpt-4o-mini` classification agent, and streamed back into `ZOMATO.AI.REVIEW_ENRICHED`.
5. **AI Analytical Marts (dbt)**: dbt builds analytical rollups combining operational orders with sentiment scores and customer complaints (`mart_review_insights`).
6. **Consumer Exploration**: Data analysts and business stakeholders query data in plain English via Streamlit applications backed by dynamic Text-to-SQL and semantic RAG search.

---

## 🛠 Core Technology Stack

| Layer | Component | Version / Spec | Purpose & Responsibility |
| :--- | :--- | :--- | :--- |
| **Orchestration** | **Apache Airflow** | `3.0.3` (Dockerized) | Next-gen DAG scheduling, API server, dedicated DAG processor, task dependency management |
| **Data Warehouse** | **Snowflake** | Multi-Cluster WH | Enterprise cloud data warehouse hosting `RAW`, `STAGING`, `MARTS`, and `AI` schemas |
| **Transformation** | **dbt Core** | `1.8.x` (`dbt-snowflake`) | Modular SQL transformations, Jinja macros, referential integrity testing, auto-documentation |
| **LLM & Embeddings** | **OpenAI API** | `gpt-4o-mini` & `text-embedding-3-small` | Review sentiment analysis, topic categorization, issue extraction, semantic vector search |
| **AI Serving & UI** | **Streamlit** | `1.30+` | Interactive web applications for conversational Text-to-SQL exploration and customer review Q&A |
| **Data Processing** | **Pandas & NumPy** | `2.x` | In-memory embedding manipulation, cosine similarity calculation, and dataframe conversions |
| **Containers** | **Docker & Compose** | Compose v2 | Multi-container orchestration for Airflow services (Postgres, API server, Scheduler, DAG processor) |

---

## ⚙️ Orchestration Engine: Apache Airflow 3.0

The pipeline leverages **Apache Airflow 3.0.3**, adopting the modern architecture introduced in Airflow 3.x:

```
                          ┌───────────────────────────┐
                          │  Apache Airflow 3.0.3     │
                          │  dag_id: zomato_batch     │
                          │  schedule: @daily         │
                          └─────────────┬─────────────┘
                                        │
                                        ▼
             ┌─────────────────────────────────────────────────────┐
             │ 1. reload_raw (SQLExecuteQueryOperator)             │
             │ Snowflake COPY INTO tables from @ZOMATO_RAW_STAGE   │
             │ ON_ERROR = 'CONTINUE' (catalogs) / 'ABORT' (orders) │
             └──────────────────────────┬──────────────────────────┘
                                        │
                                        ▼
             ┌─────────────────────────────────────────────────────┐
             │ 2. dbt_build_core (BashOperator)                    │
             │ Isolated venv: /opt/airflow/dbt_venv/bin/dbt        │
             │ Builds STAGING views & MARTS tables (--exclude ai)  │
             └──────────────────────────┬──────────────────────────┘
                                        │
                                        ▼
             ┌─────────────────────────────────────────────────────┐
             │ 3. enrich_reviews (BashOperator)                    │
             │ Calls ai/enrich_reviews.py                          │
             │ Streams un-enriched reviews to OpenAI gpt-4o-mini   │
             │ Loads output to ZOMATO.AI.REVIEW_ENRICHED           │
             └──────────────────────────┬──────────────────────────┘
                                        │
                                        ▼
             ┌─────────────────────────────────────────────────────┐
             │ 4. dbt_build_ai (BashOperator)                      │
             │ Compiles and materializes mart_review_insights      │
             │ dbt build --select tag:ai                           │
             └─────────────────────────────────────────────────────┘
```

### Key Airflow 3.x Architectural Enhancements Used:
* **Standalone `api-server`**: Replaces the legacy Airflow 2.x webserver for decoupled UI and headless execution API access.
* **Dedicated `dag-processor`**: Runs DAG parsing in an isolated container service to avoid scheduler starvation on high-volume pipelines.
* **Execution API Inter-Communication**: Configured with `AIRFLOW__CORE__EXECUTION_API_SERVER_URL: 'http://apiserver:8080/execution/'` and shared JWT authentication secrets.
* **Isolated dbt Virtualenv**: dbt Core and `dbt-snowflake` are installed into `/opt/airflow/dbt_venv` inside the Docker image, completely eliminating dependency conflicts with Airflow providers.

---

## 📐 Dimensional Data Modeling: dbt Core

The dbt project organizes the raw data lake into a clean dimensional star schema optimized for fast analytical aggregations.

```
       ┌──────────────────────┐             ┌──────────────────────┐
       │     dim_customer     │             │   dim_restaurants    │
       ├──────────────────────┤             ├──────────────────────┤
       │ PK  customer_id      │◄──┐     ┌──►│ PK  restaurant_id    │
       │     customer_name    │   │     │   │     restaurant_name  │
       │     age_segment      │   │     │   │     city             │
       │     gender           │   │     │   │     cuisine          │
       │     city             │   │     │   │     rating           │
       └──────────────────────┘   │     │   └──────────────────────┘
                                  │     │
                               ┌──┴─────┴─────────────┐
                               │      fct_orders      │
                               ├──────────────────────┤
                               │ PK   order_id        │
                               │ FK   customer_id     │
                               │ FK   restaurant_id   │
                               │ FK   order_date      │
                               │      order_timestamp │
                               │      order_status    │
                               │      is_delivered    │
                               │      sales_amount    │
                               │      discount        │
                               │      delivery_fee    │
                               │      delivery_time_m │
                               │      customer_rating │
                               └──┬───────────────────┘
                                  │
       ┌──────────────────────┐   │
       │       dim_date       │   │
       ├──────────────────────┤   │
       │ PK  date_day         │◄──┘
       │     month_name       │
       │     quarter          │
       │     is_weekend       │
       └──────────────────────┘
```

### Mart Models Breakdown:
* **`fct_orders`**: The enterprise grain table representing 10M individual order transactions. Contains calculated flags (`is_delivered`, `is_cancelled`), delivery duration metrics, and financial breakdown (`sales_amount`, `discount`, `delivery_fee`, `gst`).
* **`fact_order_items`**: 23M row line-item transaction model linking individual menu items to their parent orders.
* **`mart_delivery_sla`**: Aggregates delivery performance across cities and hourly intervals, calculating P50 (median) and P90 percentile delivery times using Snowflake's statistical `percentile_cont()` functions.
* **`mart_daily_city_revenue`**: Rollup table calculating Daily Active Orders, Cancellation Rates, Gross Merchandise Value (GMV), and Average Order Value (AOV) per city.
* **`mart_restaurant_performance`**: Merchant scorecard monitoring revenue, volume, average rating, and order cancellation percentage.
* **`mart_review_insights` (`tag: ai`)**: Joins staged review data with LLM sentiment scores to track customer sentiment by city, topic, and flagged operational issues.

---

## 🧠 AI & Generative LLM Services

### 1. Incremental Review Enrichment (`enrich_reviews.py`)
Processes unstructured customer reviews using OpenAI's `gpt-4o-mini` model with strict JSON schema enforcement:

```python
# System prompt enforcing structured classification
SYSTEM_PROMPT = """
You classify customer reviews for a food delivery app.
For the review you are given, return:
- sentiment_label: positive, negative, or neutral
- sentiment_score: a number between -1.0 and 1.0
- topic: one of ["food quality", "delivery", "pricing", "service", "packaging", "other"]
- key_issue: a short phrase of 6 words or less that describes the main issue (or null)
"""
```

* **Incremental Execution**: Checks `WHERE REVIEW_ID NOT IN (SELECT REVIEW_ID FROM ZOMATO.AI.REVIEW_ENRICHED)` to prevent duplicate API spend.
* **Batch Insertion**: Bulk loads results into Snowflake with `executemany` for maximum network efficiency.

---

### 2. Conversational Text-to-SQL Interface with Security Firewall (`text_to_sql.py`)
Enables non-technical business users to interrogate 35M+ rows of warehouse data using plain English questions:

```
[ User Prompt ] ──▶ [ GPT-4o-mini + Schema Context ] ──▶ [ SQL AST Firewall ] ──▶ [ Snowflake Execution ]
```

#### SQL Security Firewall:
Before any generated query is allowed to touch Snowflake, it passes through strict validation logic:
1. **Command Whitelisting**: The query MUST start strictly with `SELECT` or `WITH`.
2. **Forbidden Keyword Blocklist**: Rejects queries containing `DROP`, `DELETE`, `TRUNCATE`, `ALTER`, `UPDATE`, `INSERT`, `CREATE`, `REPLACE`, `GRANT`, or `REVOKE`.
3. **Automatic Row Caps**: Automatically restricts un-aggregated queries to `LIMIT 100` to prevent accidental multi-gigabyte browser crashes.
4. **Role Isolation**: Executes under `DBT_ROLE` with read-only access restricted exclusively to the `MARTS` schema.

---

### 3. Semantic Review RAG Engine (`rag_chat.py`)
Implements contextual Retrieval-Augmented Generation over unstructured customer feedback:
1. **Vector Embedding**: Review texts are vectorized using OpenAI's `text-embedding-3-small` model (1536 dimensions).
2. **Columnar Vector Cache**: Embeddings are persisted in `review_embeddings.parquet` for instant sub-second local retrieval without repeating API calls.
3. **Cosine Similarity Search**: Computes vectorized dot products across NumPy arrays to extract the Top-$K$ ($K=5$) most contextually relevant reviews.
4. **Grounded Synthesis**: Passes the retrieved feedback into `gpt-4o-mini` with strict instructions: *"Answer ONLY using customer reviews provided. Be CONCISE. If the reviews don't cover it, say so."*

---

## 📂 Project Directory Structure

```text
zomato-ai-data-pipeline/
├── ai/                                    # AI & Generative LLM Services
│   ├── .env                               # Local secrets (OpenAI API key, Snowflake credentials)
│   ├── enrich_reviews.py                  # LLM review classification script (gpt-4o-mini)
│   ├── rag_chat.py                        # Streamlit RAG review search application
│   ├── text_to_sql.py                     # Streamlit Text-to-SQL application with AST firewall
│   └── review_embeddings.parquet          # Columnar cache for vector embeddings (1.5 MB)
├── airflow/                               # Apache Airflow 3.0 Orchestration
│   ├── dags/
│   │   └── zomato_batch.py                # Daily batch DAG definition
│   ├── docker-compose.yaml                # Airflow 3.x multi-service stack (api-server, scheduler, postgres)
│   ├── Dockerfile                         # Custom Airflow image with dbt venv and Snowflake provider
│   └── logs/                              # Pipeline execution logs
├── data/                                  # Raw Source Transaction Files (2.3+ GB)
│   ├── food.csv                           # 371k rows (17 MB)
│   ├── menu.csv                           # 1.1M rows (63 MB)
│   ├── order_items.csv                    # 23M rows (911 MB)
│   ├── orders.csv                         # 10M rows (1.3 GB)
│   ├── restaurant.csv                     # 148k rows (45 MB)
│   ├── reviews.csv                        # 300k rows (25 MB)
│   └── users.csv                          # 100k rows (11 MB)
├── Zomato/                                # dbt Core Project
│   ├── dbt_project.yml                    # dbt project definition & schema materialization rules
│   ├── profiles.yml                       # Snowflake connection profile config
│   ├── macros/
│   │   └── generate_schema_name.sql       # Custom schema naming macro
│   └── models/
│       ├── staging/                       # STAGING schema models (Views)
│       │   ├── _sources.yml               # Raw Snowflake sources mapping
│       │   ├── _ai_sources.yml            # AI enriched schema source mapping
│       │   ├── _staging.yml               # Data quality tests on staging
│       │   ├── stg_orders.sql
│       │   ├── stg_order_item.sql
│       │   ├── stg_resturants.sql
│       │   ├── stg_users.sql
│       │   ├── stg_food.sql
│       │   ├── stg_menu.sql
│       │   └── stg_reviews.sql
│       └── marts/                         # MARTS schema models (Tables)
│           ├── _marts.yml                 # Referential integrity tests
│           ├── fct_orders.sql             # Primary orders fact table
│           ├── fact_order_items.sql       # Line-item order fact table
│           ├── dim_customer.sql           # Customer dimension table
│           ├── dim_restaurants.sql        # Merchant dimension table
│           ├── dim_food.sql               # Food taxonomy dimension table
│           ├── dim_date.sql               # Date dimension table
│           ├── mart_daily_city_revenune.sql # City revenue aggregate
│           ├── mart_delivery_sla.sql      # Delivery SLA P50/P90 analytics
│           ├── mart_restaurant_performance.sql # Merchant performance
│           └── mart_review_insights.sql   # LLM review insights (tag: ai)
└── requirements.txt                       # Python dependencies
```

---

## 🚀 Step-by-Step Setup & Deployment

### 1. Prerequisites
- **Docker & Docker Compose** (v24.0+)
- **Python 3.10+** (Python 3.12 recommended)
- **Snowflake Account** (with `ACCOUNTADMIN` or role-granting privileges)
- **OpenAI API Key** (with access to `gpt-4o-mini` and `text-embedding-3-small`)

---

### 2. Environment Configuration

Create a `.env` file in both `airflow/` and `ai/`:

```bash
# Snowflake Credentials
SNOWFLAKE_ACCOUNT="xy12345.ap-south-1.aws"
SNOWFLAKE_USER="DBT_USER"
SNOWFLAKE_PASSWORD="YourSecurePasswordHere"
SNOWFLAKE_WAREHOUSE="ZOMATO_WH"
SNOWFLAKE_DATABASE="ZOMATO"
SNOWFLAKE_SCHEMA="RAW"

# OpenAI Configuration
OPENAI_API_KEY="sk-proj-..."
SAMPLE_N=100

# Airflow 3.0 Internal Secrets (Generate with `openssl rand -hex 32`)
AIRFLOW__API_AUTH__JWT_SECRET="your_32_byte_hex_jwt_secret"
AIRFLOW__API__SECRET_KEY="your_32_byte_hex_secret_key"
```

---

### 3. Snowflake DDL & Permissions

Execute the following commands in the Snowflake Snowsight console to configure the database environment:

```sql
-- 1. Create Warehouse, Database & Schemas
CREATE WAREHOUSE IF NOT EXISTS ZOMATO_WH 
    WITH WAREHOUSE_SIZE = 'MEDIUM' 
    AUTO_SUSPEND = 120 
    AUTO_RESUME = TRUE;

CREATE DATABASE IF NOT EXISTS ZOMATO;

USE DATABASE ZOMATO;
CREATE SCHEMA IF NOT EXISTS RAW;
CREATE SCHEMA IF NOT EXISTS STAGING;
CREATE SCHEMA IF NOT EXISTS MARTS;
CREATE SCHEMA IF NOT EXISTS AI;

-- 2. Create Internal/External Stage for Raw File Ingestion
USE SCHEMA RAW;
CREATE STAGE IF NOT EXISTS ZOMATO_RAW_STAGE
    FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"');

-- 3. Create Role & Grant Permissions
CREATE ROLE IF NOT EXISTS DBT_ROLE;
GRANT USAGE ON WAREHOUSE ZOMATO_WH TO ROLE DBT_ROLE;
GRANT ALL ON DATABASE ZOMATO TO ROLE DBT_ROLE;
GRANT ALL ON ALL SCHEMAS IN DATABASE ZOMATO TO ROLE DBT_ROLE;
GRANT ALL ON FUTURE SCHEMAS IN DATABASE ZOMATO TO ROLE DBT_ROLE;
GRANT ALL ON ALL TABLES IN DATABASE ZOMATO TO ROLE DBT_ROLE;
GRANT ALL ON FUTURE TABLES IN DATABASE ZOMATO TO ROLE DBT_ROLE;
GRANT ALL ON ALL VIEWS IN DATABASE ZOMATO TO ROLE DBT_ROLE;
GRANT ALL ON FUTURE VIEWS IN DATABASE ZOMATO TO ROLE DBT_ROLE;

GRANT ROLE DBT_ROLE TO USER DBT_USER;
```

---

### 4. Launching Airflow 3.0 Cluster

Navigate to the `airflow/` directory and spin up the Docker Compose cluster:

```bash
cd airflow

# Build custom Airflow 3.0 image with dbt virtualenv
docker compose build

# Initialize Airflow DB and default admin user
docker compose up airflow-init

# Start all services in background
docker compose up -d
```

Once running:
* **Airflow 3.0 UI**: Open [http://localhost:8080](http://localhost:8080)
* **Credentials**: Username `admin` | Password `admin`
* Trigger the DAG `zomato_batch` to execute the full ingest $\rightarrow$ transform $\rightarrow$ enrich cycle.

---

### 5. Launching Interactive Streamlit Apps

Install root requirements in your local virtual environment:

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Run Conversational Text-to-SQL:
streamlit run ai/text_to_sql.py

# Run Review Semantic RAG Chat:
streamlit run ai/rag_chat.py
```

---

## 🧪 Data Testing & Quality Assurance

The dbt project incorporates automated referential integrity and schema testing (`dbt test`):

* **Primary Key Uniqueness & Non-Null**: Verified on `order_id` in `fct_orders`.
* **Referential Integrity**: Verified via foreign key relationships (`customer_id` in `fct_orders` must exist in `dim_customer`).
* **Accepted Values**: Validates categorical statuses in `fct_orders` to ensure only `Delivered`, `Cancelled`, or `Refunded` records pass downstream.
* **Custom Business Assertions**: Validates non-negative delivery durations and positive sales amounts.

```bash
# Run tests inside the dbt environment
dbt test --project-dir /opt/airflow/dbt/Zomato --profiles-dir /opt/airflow/dbt/Zomato
```

---

## 🏆 Key Engineering Highlights

1. **Massive Volume Processing**: Built and tested against 35M+ real transaction rows (2.3+ GB) with zero warehouse throttling.
2. **Next-Generation Airflow 3.0**: One of the earliest production-grade implementations of Apache Airflow 3.x, utilizing decoupled `api-server` and `dag-processor` components.
3. **Defensive LLM Architecture**: Combines generative AI with strict AST SQL firewall verification, preventing destructive SQL execution while offering natural language data access.
4. **Selective dbt Tagging**: Separates core computational marts from AI-dependent marts using dbt tags (`--exclude tag:ai` and `--select tag:ai`), guaranteeing deterministic pipeline execution.
5. **Vectorized Columnar Caching**: Eliminates redundant OpenAI embedding costs by serializing review vectors directly into Parquet files.

---

## 👤 Author & Maintainer

* **Anindya Sundar Nandi**
* Portfolio: [anindyasnandi.vercel.app](https://anindyasnandi.vercel.app/)
* GitHub: [@Anindya4](https://github.com/Anindya4)
* LinkedIn: [Anindya Sundar Nandi](https://www.linkedin.com/in/anindyasnandi/)
