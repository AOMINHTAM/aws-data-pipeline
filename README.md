# 🚀 AWS E-Commerce End-to-End Modern Data Pipeline (V5 — CloudFormation IaC, Fault-Tolerant ELT & CloudOps)

[![AWS](https://img.shields.io/badge/AWS-CloudFormation%20%7C%20S3%20%7C%20SQS%20%2B%20DLQ%20%7C%20CloudWatch%20%7C%20SNS%20%7C%20Redshift-232F3E?logo=amazon-aws&logoColor=white)](https://aws.amazon.com/)
[![dbt](https://img.shields.io/badge/dbt-Core%20v1.8+-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Apache Airflow](https://img.shields.io/badge/Airflow%203-Astro%20CLI%20%7C%20Cosmos-017CEE?logo=apache-airflow&logoColor=white)](https://airflow.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![CI](https://img.shields.io/badge/CI-Ruff%20%7C%20cfn--lint%20%7C%20SQLFluff%20%7C%20UnitTests%20%7C%20dbt%20%7C%20Astro-2EA44F?logo=githubactions&logoColor=white)](.github/workflows/ci.yml)

An **event-driven, fault-tolerant ELT Data Pipeline** built as a personal Cloud Engineering project on **AWS** using **Infrastructure as Code (AWS CloudFormation)**, **Amazon S3 (Versioned Data Lake)**, **Amazon SQS + Dead-Letter Queue (DLQ)**, **Amazon CloudWatch (4 Alarms) + Amazon SNS**, **Amazon Redshift Serverless**, **dbt Core**, and **Apache Airflow 3 (Astro CLI & Astronomer Cosmos)**.

> 🌐 **Portfolio Case Study & Diagrams:** [View V5 Case Study on Portfolio →](https://aominhtam-portfolio.vercel.app/projects/aws-data-pipeline.html)  
> 📌 **Live Verification Status (`5.0.0` → `5.4.0`):** Tag **`5.0.0`** passed full live E2E AWS CloudFormation + Airflow 3 + SQS DLQ + CloudWatch/SNS Redrive verification (`17/17` tasks). Release **`5.3.0`** upgraded the Gold layer to a **2-Fact / 2-Dimension Star Schema** (`146` tests), and release **`5.4.0`** adds a **dbt MetricFlow Semantic Layer** (`5` semantic models, `36` metrics, `5` saved queries, `metricflow_time_spine`), **`dim_sellers`** + **3-stage SLA breakdown** (`payment_approval_days`, `seller_handling_days`, `carrier_transit_days`, `is_seller_late_dispatch`), **Dual-Target Redshift + DuckDB local (`$0`)**, and **`161` 3-layer dbt tests** — **LIVE verified on Amazon Redshift Serverless** (targeted full-refresh `PASS=74, WARN=0, ERROR=0` [`216.19s`]; incremental `PASS=63, WARN=0, ERROR=0` [`122.74s`]; all `5` saved queries & KPI packs matched DuckDB `$0` full build `PASS=174, WARN=1, ERROR=0`) plus `28/28` Python/Semantic unit tests, `Ruff`, `cfn-lint`, and `SQLFluff` in GitHub Actions CI.

Upgraded from the **V4 (`v4.0.1`)** Event-Driven Data Core into **V5 Production CloudOps (AWS First Cloud Journey Standard)**:
* **100% Reproducible CloudFormation IaC ([`infra/cloudformation/template.yaml`](infra/cloudformation/template.yaml)):** Provisions 15 core resources (and 4 conditional FinOps/Redshift resources) with **Native Stack Auto-Rollback**, `cfn-lint` CI validation, and 1-command versioned bucket clean-up (`make cfn-delete`).
* **Resilient Ingestion & Poison Message Isolation:** Amazon S3 emits `s3:ObjectCreated:*` notifications into `SqsMainQueue` (`VisibilityTimeout=900s`, `Long Polling 20s`). Empty or malformed CSVs are blocked by [`ensure_non_empty_stage`](include/ingestion_guards.py) inside an explicit per-table `TEMP TABLE` + `DELETE/INSERT` transaction (`autocommit=False`), and repeated failures (`maxReceiveCount=3`) isolate into `SqsDeadLetterQueue` (`RedriveAllowPolicy: byQueue`) for safe **DLQ Redrive** after remediation.
* **Active 4-Alarm CloudWatch & SNS Alerting:** Monitors DLQ arrivals (`>= 1`), SLA queue age (`> 600s`), sustained in-flight activity (`>= 1` for 15m), and backlog volume (`>= 20`), dispatching instant email alerts via `PipelineAlertTopicPolicy` + Amazon SNS.
* **Ingestion Audit Ledger & Deterministic Safe ACK:** Tracks per-run lifecycle transitions (`SWAPPED` → `ARCHIVED` → `COMPLETED` / `FAILED`) in [`ops.pipeline_ingestion_audit`](scripts/create_ops_audit_table.sql), archives to deterministic `archive/<audit_id>/<filename>` paths, refreshes SQS `VisibilityTimeout` across stages, and blocks premature ACKs via [`verify_safe_to_ack_when_raw_missing`](include/ingestion_guards.py).

---

## 🎯 Business Problems Solved & Analytical Use Cases

Raw Olist marketplace feeds arrive across **9 fragmented CSVs** with Portuguese category names, split/installment payments, and a new `customer_id` generated per order (masking repeat buyers). This pipeline turns those operational dumps into a governed **Kimball Star Schema** (`public_marts`) and **4 BI-ready datasets** answering core e-commerce questions:

| Stakeholder | Business Problem Solved | How the Pipeline Resolves It |
| :--- | :--- | :--- |
| **Finance & Sales** | Reconciling merchandise value, shipping fees, invoice totals, and installment-adjusted cash collected | [`fct_orders.sql`](dbt/models/marts/fct_orders.sql) separates `total_item_value`, `total_freight_value`, `total_order_cost`, and `total_payment_value`, ranking `primary_payment_type` by **highest payment value** alongside `max_installments`. |
| **CRM & Marketing** | Measuring true unique buyers, repeat-purchase rate, and accurate Customer Lifetime Value (LTV) | [`dim_customers.sql`](dbt/models/marts/dim_customers.sql) aggregates full order/payment history at **`customer_unique_id` grain** (`first_order_date`, `most_recent_order_date`, `total_orders`, `lifetime_spend`) and segments `One-Time Customer` vs. `Returning Customer` — preserved across incremental runs. |
| **Operations & Logistics** | Tracking Delivery SLA compliance across states/cities, isolating Seller vs. Carrier delays, and quantifying delay impact on ratings | [`fct_orders.sql`](dbt/models/marts/fct_orders.sql), [`fct_order_items.sql`](dbt/models/marts/fct_order_items.sql), and [`dim_sellers.sql`](dbt/models/marts/dim_sellers.sql) split delivery into 3 non-negative stages (`payment_approval_days`, `seller_handling_days`, `carrier_transit_days`), track `is_seller_late_dispatch`, and standardize `delivery_status` (`On Time`, `Delayed`, `Pending Delivery`) linked to `review_score`. |
| **Merchandising** | Reporting sales and shipping weight in standardized English product categories | [`stg_products.sql`](dbt/models/staging/stg_products.sql) fixes raw schema typos (`_lenght` → `_length`) and [`dim_products.sql`](dbt/models/marts/dim_products.sql) translates `category_name` with physical dimensions/weight. |
| **Governance & FinOps** | Delivering fresh metrics without risking wiped dashboards or idle cloud spend | Event-driven ingestion updates Redshift on arrival, `ensure_non_empty_stage` + `validate_csv_header` block corrupt loads, `ops.pipeline_ingestion_audit` tracks lineage, and decoupled `exports/` CSVs power Power BI at `$0` idle RPU. |

> 📖 **Full Business & Analytics Breakdown:** [`docs/BUSINESS_CASE.md`](docs/BUSINESS_CASE.md) | [`Bản Tiếng Việt`](docs/BUSINESS_CASE.vi.md)

---

## 🏛️ System Architecture: V4 Data Core vs. V5 CloudOps & Resilience

<table width="100%">
  <tr>
    <th width="50%">V4 (v4.0.1) — Event-Driven Data Core</th>
    <th width="50%">V5 — CloudFormation IaC, DLQ &amp; CloudOps (Current)</th>
  </tr>
  <tr>
    <td align="center">
      <a href="images/architecture_v4.png">
        <img src="images/architecture_v4.png" alt="V4 Event-Driven Architecture" width="100%" />
      </a>
    </td>
    <td align="center">
      <a href="images/architecture_v5.png">
        <img src="images/architecture_v5.png" alt="V5 CloudOps & Resilience Architecture" width="100%" />
      </a>
    </td>
  </tr>
</table>

> *Tip: Click either diagram to inspect full resolution (`V2` baseline [`images/architecture.png`](images/architecture.png) • `V3` [`images/architecture_v3.png`](images/architecture_v3.png) • `V4` [`images/architecture_v4.png`](images/architecture_v4.png) • `V5` [`images/architecture_v5.png`](images/architecture_v5.png)). Editable Draw.io sources are stored alongside each PNG.*

### Architectural Evolution (V2 → V4 → V5)

| Dimension | V2 (Manual Baseline) | V4 (`v4.0.1` — Event-Driven Core) | **V5 (`v5.0.0` — Production CloudOps)** |
| :--- | :--- | :--- | :--- |
| **Provisioning & Rollback** | Manual AWS Console / CLI | Code & CI in Git; AWS infra manual | **100% AWS CloudFormation IaC (`infra/cloudformation/template.yaml`)** with Change Sets, Native Auto-Rollback, `cfn-lint` CI, and `make cfn-delete` (S3 version purge). |
| **Trigger & Asset Parsing** | Manual UI trigger (`schedule=None`) | Airflow 3 `Asset` + `AssetWatcher` (`SqsSensorTrigger`, Long Poll `20s`, zero `*/5` cron) | Same zero-cron `AssetWatcher`, hardened for Airflow 3 `TriggeringAssetEventsAccessor` (`collections.abc.Mapping`) + `ChangeMessageVisibility` heartbeat across stages. |
| **Fault Tolerance (SQS)** | Coupled execution | `VisibilityTimeout=900s` + duplicate check | **`SqsDeadLetterQueue` (`maxReceiveCount=3`, 14-day retention, `RedriveAllowPolicy: byQueue`)** + 1-command **DLQ Redrive** (`start-message-move-task`). |
| **Ingestion & Safe ACK** | Static manual `COPY` | Per-table `TEMP TABLE` swap + Empty-Stage Guard | Adds **`ops.pipeline_ingestion_audit`** (`SWAPPED` → `ARCHIVED` → `COMPLETED` / `FAILED`), **deterministic `archive/<audit_id>/`**, and Safe ACK verification (`verify_safe_to_ack_when_raw_missing`). |
| **IAM & Storage Security** | Single broad IAM setup | `RedshiftS3ReadOnlyRole` (STS) + `.env` | **Split Least-Privilege IAM:** `RedshiftS3ReadOnlyRole` scoped strictly to `raw/*`; `AirflowRuntimePolicy` (no `archive/*` delete); `DlqOperatorPolicy`; **S3 Versioning + Lifecycle + AES256**. |
| **Observability & Alerting** | Manual log check | GitHub Actions 3-job CI | **4 CloudWatch Alarms** (`DLQ >= 1`, `Age > 600s`, `InFlight >= 1 for 15m`, `Backlog >= 20`) + **`PipelineAlertTopicPolicy`** + **Amazon SNS Email Notifications**. |
| **Data Modeling & Quality (dbt)** | Basic full rebuilds | Incremental `fct_orders` (4-source `affected_order_ids`, `delivery_status`) + LTV `dim_customers` | **2-Fact / 3-Dim Star Schema** (`fct_orders`, `fct_order_items`, `dim_customers`, `dim_products`, `dim_sellers`) + **dbt MetricFlow Semantic Layer** (`5` semantic models, `36` metrics, `5` saved queries, Dual-Target Redshift + DuckDB `$0`), **`161` 3-layer dbt tests** + `SQLFluff` CI. |

---

## 📸 V5 Live Verification Evidence (AWS & Airflow 3)

### 1. Happy Path E2E: Airflow 3 `AssetWatcher` (`17/17` Green) & Audit Ledger
Replaying `product_category_name_translation.csv` into `s3://<v5-bucket>/raw/` triggered `AssetWatcher` automatically with **zero empty runs**, completing all **17/17 tasks** (`00:03:52`), recording `SWAPPED` → `ARCHIVED` → `COMPLETED` (`71` rows) in `ops.pipeline_ingestion_audit`, archiving deterministically, and ACKing SQS cleanly:

<table width="100%">
  <tr>
    <th width="50%">Airflow 3 Event-Driven Run (17/17 Tasks Success)</th>
    <th width="50%">Redshift Audit Ledger (<code>ops.pipeline_ingestion_audit</code>)</th>
  </tr>
  <tr>
    <td align="center">
      <img src="images/airflow_v5_asset_watcher_run.png" alt="Airflow V5 Asset Triggered Green Run" width="100%" />
    </td>
    <td align="center">
      <img src="images/redshift_v5_ops_audit_table.png" alt="Redshift ops.pipeline_ingestion_audit SWAPPED ARCHIVED COMPLETED" width="100%" />
    </td>
  </tr>
</table>

---

### 2. Fault Tolerance Verified: Empty CSV → Empty-Stage Guard → SQS DLQ → CloudWatch Alarms → SNS Email → Redrive Recovery
Uploading a header-only CSV (`0` data rows) triggered `ensure_non_empty_stage`, rolled back cleanly (**preserving all `71` rows** in `raw_data.product_category_name_translation`), logged `FAILED` (`rows_loaded=0`) in `ops.pipeline_ingestion_audit`, routed the poison event to **`olist-v5-s3-raw-arrival-dlq-dev`** after `maxReceiveCount=3`, tripped **CloudWatch Alarms**, and delivered a real alert email to Gmail via **Amazon SNS**. After restoring a valid CSV and running **SQS DLQ Redrive**, the recovery run passed **17/17 tasks** and **all 4/4 CloudWatch Alarms returned to `OK`**:

<table width="100%">
  <tr>
    <th width="50%">1) Empty-Stage Guard Error Log (Data Preserved)</th>
    <th width="50%">2) SQS DLQ Isolates Poison Message (Available: 1)</th>
  </tr>
  <tr>
    <td align="center">
      <img src="images/airflow_v5_empty_stage_guard_log.png" alt="Empty-Stage Guard ValueError Log" width="100%" />
    </td>
    <td align="center">
      <img src="images/sqs_v5_dlq_messages.png" alt="SQS DLQ 1 Message Isolated" width="100%" />
    </td>
  </tr>
  <tr>
    <th width="50%">3) CloudWatch 4 Alarms Monitoring (In Alarm State)</th>
    <th width="50%">4) Real-Time Amazon SNS Alert Email in Gmail</th>
  </tr>
  <tr>
    <td align="center">
      <img src="images/cloudwatch_v5_alarms_in_alarm.png" alt="CloudWatch 4 Alarms In Alarm" width="100%" />
    </td>
    <td align="center">
      <img src="images/gmail_v5_sns_dlq_alarm.png" alt="Gmail SNS DLQ Alarm Notification" width="100%" />
    </td>
  </tr>
</table>

---

### 3. dbt Data Lineage Graph
Dependency lineage from 9 `raw_data` sources through 7 `public_staging` views into the 3 Kimball Star Schema `public_marts` tables:

![dbt Lineage Graph](images/dbt_lineage.png)

---

## 💡 Key Engineering Highlights & Best Practices

### 1. Declarative AWS CloudFormation IaC & Operations Runbook (`infra/` & `docs/`)
* **Circular Dependency-Free S3 + SQS + DLQ:** [`infra/cloudformation/template.yaml`](infra/cloudformation/template.yaml) constructs bucket and queue ARNs via `!Sub` inside `SqsMainQueuePolicy` and `SqsDeadLetterQueue.RedriveAllowPolicy` with `DependsOn: SqsMainQueuePolicy` on `S3RawBucket`, guaranteeing clean single-pass `CREATE_COMPLETE` and Native Auto-Rollback on errors.
* **FinOps-Safe Toggle (`DeployRedshift=true/false`):** Allows testing the full S3 + SQS + DLQ + 4 CloudWatch Alarms + SNS + IAM stack within AWS Always Free allowances while reusing an existing Redshift Serverless workgroup, or provisioning a VPC-secured Redshift Serverless workgroup (`PubliclyAccessible=false`, `SecurityGroupIds`, `SubnetIds`, `/32` CIDR) from scratch.
* **Disaster Recovery & Clean-up Runbook:** Bilingual [`docs/OPERATIONS_RUNBOOK.md`](docs/OPERATIONS_RUNBOOK.md) | [`Tiếng Việt`](docs/OPERATIONS_RUNBOOK.vi.md) covers Change Sets, Stack Rollback, DLQ Redrive, Redshift Serverless Recovery Points/Snapshots, S3 Event Replay, `ops.pipeline_ingestion_audit` queries, and 1-command `make cfn-delete` (powered by [`scripts/empty_versioned_bucket.py`](scripts/empty_versioned_bucket.py)).

### 2. Event-Driven Ingestion, Audit Ledger & Safe ACK
* **Airflow 3 `AssetWatcher` (`Mapping` Support & `sequencer` Ordering):** [`include/sqs_parser.py`](include/sqs_parser.py) supports both `dict` and Airflow 3 `TriggeringAssetEventsAccessor` (`collections.abc.Mapping`), enforces S3 hex `sequencer` ordering when coalescing out-of-order SQS Standard deliveries for the same key, and is verified by `23/23` Python unit tests in [`tests/`](tests/).
* **Two-Phase Batch Staging (DB Atomicity vs. Cross-System Orchestration):** Validates CSV headers (`validate_csv_header`), stages all batch CSVs into Redshift `TEMP TABLE`s, enforces [`ensure_non_empty_stage`](include/ingestion_guards.py) (`staged_rows > 0`), and executes `DELETE + INSERT` + `SWAPPED` audit logging inside the same explicit `autocommit=False` Redshift transaction (DB-level atomicity—*not* a distributed 2PC transaction across S3/SQS).
* **At-Least-Once Delivery, Version-Pinned Archive & Deterministic Safe ACK:** SQS enforces **at-least-once** delivery (not strict exactly-once transport). [`dags/ecommerce_pipeline_dag.py`](dags/ecommerce_pipeline_dag.py) refreshes `VisibilityTimeout=900s` (fail-closed prior to S3 modifications), copies the exact S3 object `VersionId` via [`build_s3_copy_source`](include/ingestion_guards.py) into cross-run deterministic `archive/<audit_id>/<filename>`, logs `SWAPPED` → `ARCHIVED` → `COMPLETED` (or `FAILED`), defers multi-record SQS ACKs until batch completion, and enforces [`verify_safe_to_ack_when_raw_missing`](include/ingestion_guards.py) in both Task 1 and Task 3 so duplicate redeliveries remain idempotent and a missing `raw/` object never causes a blind SQS ACK.
* **Testing & CI Separation (CI Gates + Live Redshift Verification):**
  * *GitHub Actions CI (executed on every push/PR to `main`):* Ruff lint, `cfn-lint`, `SQLFluff` (Redshift dialect across `dbt/models/` and `dbt/tests/*.sql` via [`.sqlfluff`](.sqlfluff)), `28/28` Python & Semantic Layer unit tests (`test_ingestion_guards.py`, `test_sqs_parser.py`, `test_semantic_layer.py` compiling all `36` metrics & `5` saved queries on both Redshift & DuckDB dialects), offline `dbt parse` compiling all `14` models & **`161` dbt tests** (`$0` AWS cost), and Astro Docker build + `5/5` DAG pytest cases (`0` import errors).
  * *Live Redshift Serverless & Local DuckDB Verification (`5.4.0` — `161` 3-Layer dbt Tests + Semantic Layer):*
    * **Redshift Serverless Full-Refresh (`metricflow_time_spine`, `stg_sellers`, `dim_sellers`, `dim_customers`, `fct_orders`, `fct_order_items`):** **`PASS=74, WARN=0, ERROR=0`** (`216.19s`); **Redshift Incremental (`fct_orders`, `fct_order_items`, `dim_customers`):** **`PASS=63, WARN=0, ERROR=0`** (`122.74s`); live MetricFlow queries (`--backend redshift`) across all KPI packs & `5` saved queries verified with exact parity to DuckDB.
    * **Local DuckDB `$0` Full-Refresh (`dbt build --full-refresh --target local_duckdb`):** **`PASS=174, WARN=1, ERROR=0`** (`25.12s`, `1` calibrated `WARN` on untranslated Olist categories).

### 3. Cloud Security & FinOps
* **Split Least-Privilege IAM:** `RedshiftS3ReadOnlyRole` reads strictly `raw/*` via STS `AssumeRole` (`aws:SourceAccount` constrained); `AirflowRuntimePolicy` handles `SqsMainQueue` + S3 `raw/*` (`GET/DELETE`) & `archive/*` (`GET/PUT`, no `DELETE`); `DlqOperatorPolicy` isolates DLQ inspection and `StartMessageMoveTask` redrive permissions; `PipelineAlertTopicPolicy` locks SNS publishing to account CloudWatch alarms.
* **Workload-Driven Compute:** Stopping Astro (`astro dev stop`) halts SQS polling immediately (`$0` compute), `ecommerce_dbt_full_refresh_maintenance` starts paused (`is_paused_upon_creation=True`), S3 Lifecycle expires `archive/` after 90 days and noncurrent versions after 30 days, and [`scripts/export_to_csv.py`](scripts/export_to_csv.py) exports clean marts to `exports/` for offline Power BI analysis.

### 4. Data Modeling, Semantic Layer & Redshift Physical Design
* **`raw_data` (Bronze):** 9 raw Olist tables (`99,441` orders, `112,650` items, `3,095` sellers), guarded by `44` dbt source tests.
* **`public_staging` (Silver - Views):** 8 views (`stg_orders`, `stg_order_items`, `stg_payments`, `stg_reviews`, `stg_customers`, `stg_products`, `stg_category_translation`, `stg_sellers`) standardizing types and fixing upstream column typos, guarded by `48` dbt contract & FK tests.
* **`public_marts` (Gold — 2 Facts + 3 Dimensions + Time Spine with Redshift `DISTKEY` / `SORTKEY`, guarded by `63` schema + `6` singular tests):**
  * **`fct_orders` (`incremental`, `delete+insert` | `DISTKEY(customer_unique_id)`, `SORTKEY(order_purchase_timestamp, order_status)`):** Order-level Fact (`99,441` rows) with multi-source `affected_order_ids` CTE, FK `customer_unique_id` colocated with `dim_customers`, `total_order_cost`, `primary_payment_type`, 3-stage non-negative SLA breakdown (`payment_approval_days`, `seller_handling_days`, `carrier_transit_days`), `is_delayed`, and `delivery_status`.
  * **`fct_order_items` (`incremental`, `delete+insert` | `DISTKEY(order_id)`, `SORTKEY(order_purchase_timestamp, product_id)`):** Line-item Fact (`112,650` rows, surrogate `order_item_key`) connecting `dim_products`, `dim_sellers`, `fct_orders`, and `dim_customers` with `seller_handling_days`, `carrier_transit_days`, and `is_seller_late_dispatch`.
  * **`dim_customers` (`incremental`, `delete+insert` | `DISTKEY(customer_unique_id)`, `SORTKEY(customer_unique_id, most_recent_order_date)`):** True person-level Dimension (**`96,096` rows**, `unique_key='customer_unique_id'`) eliminating LTV double-counting (`assert_dim_customers_ltv_matches_fct_orders`).
  * **`dim_products` (`table` | `DISTSTYLE ALL`, `SORTKEY(category_name, product_id)`):** Product catalog (`32,951` rows) with English `category_name`.
  * **`dim_sellers` (`table` | `DISTSTYLE ALL`, `SORTKEY(state, seller_id)`):** Seller catalog (`3,095` rows) enabling Seller-vs-Carrier SLA root-cause analysis.
  * **`metricflow_time_spine` (`table` | `DISTSTYLE ALL`, `SORTKEY(date_day)`):** Continuous daily calendar (`2016-01-01` – `2020-12-31`, pure compute-node SQL) powering the Semantic Layer.
* **dbt MetricFlow Semantic Layer (`5` Semantic Models, `36` Governed Metrics, `5` Saved Queries):**
  * Declared in [`dbt/models/marts/semantic_models.yml`](dbt/models/marts/semantic_models.yml) and [`dbt/models/marts/metrics.yml`](dbt/models/marts/metrics.yml) so BI, CLI ([`scripts/query_semantic_metrics.py`](scripts/query_semantic_metrics.py)), and downstream apps share one governed metric contract across **Amazon Redshift Serverless** (`--backend redshift`) and **local DuckDB `$0`** (`--backend duckdb`, loaded via [`scripts/load_local_duckdb.py`](scripts/load_local_duckdb.py)).

---

## 📂 Project Structure

```text
aws_data_pipeline/
├── .github/
│   └── workflows/
│       └── ci.yml                            # CI: Ruff lint, cfn-lint, unit tests, dbt parse, Astro Docker DAG import test
├── infra/
│   └── cloudformation/
│       └── template.yaml                     # Declarative CloudFormation IaC (S3, SQS+DLQ, IAM, 4 Alarms, SNS, Budget, Redshift)
├── dags/
│   ├── ecommerce_pipeline_dag.py             # V5 Event-Driven DAG (AssetWatcher -> Temp Swap & Audit -> Cosmos dbt -> Safe ACK)
│   └── ecommerce_weekly_full_refresh_dag.py  # Optional weekly dbt --full-refresh DAG (paused by default for $0 FinOps)
├── dbt/
│   ├── dbt_project.yml                       # dbt project configuration & materializations
│   ├── profiles.yml                          # Dual-target profile: dev (Redshift) + local_duckdb ($0)
│   ├── macros/                               # Cross-DB date macros (Redshift + DuckDB)
│   ├── models/
│   │   ├── staging/                          # Staging layer (8 views + sources.yml [44] + schema.yml [48])
│   │   └── marts/                            # 2 Facts, 3 Dims, time_spine + MetricFlow semantic_models.yml & metrics.yml
│   └── tests/                                # Custom generic test macros (generic/) + 6 singular reconciliation tests
├── include/
│   ├── ingestion_guards.py                   # Empty-stage guard, deterministic archive key, and Safe ACK verifier
│   ├── semantic_layer.py                     # dbt MetricFlow engine wrapper for DuckDB ($0), Redshift & offline explain
│   └── sqs_parser.py                         # SQS S3 Event JSON parser, Mapping accessor extractor & deduplicator
├── docs/
│   ├── BUSINESS_CASE.md                      # Business problems solved, stakeholder KPIs & BI consumption contract (EN)
│   ├── BUSINESS_CASE.vi.md                   # Business problems solved, stakeholder KPIs & BI consumption contract (VI)
│   ├── V5_DEEP_DIVE.md                       # Detailed V5 CloudFormation, Fault-Tolerance, Observability & FinOps Deep Dive (EN)
│   ├── V5_DEEP_DIVE.vi.md                    # Detailed V5 CloudFormation, Fault-Tolerance, Observability & FinOps Deep Dive (VI)
│   ├── OPERATIONS_RUNBOOK.md                 # V5 Operations, Rollback, DLQ Redrive, DR & Clean-up Runbook (EN)
│   ├── OPERATIONS_RUNBOOK.vi.md              # V5 Operations, Rollback, DLQ Redrive, DR & Clean-up Runbook (VI)
│   ├── RETROSPECTIVE.md                      # Engineering retrospective & V2->V5 verification report (EN)
│   └── RETROSPECTIVE.vi.md                   # Engineering retrospective & V2->V5 verification report (VI)
├── tests/
│   ├── dags/test_dag_example.py              # Pytest DAG validation (imports, tags, retries >= 2)
│   ├── test_ingestion_guards.py              # Unit tests for header, empty-stage, VersionId & Safe ACK (12/12 passing)
│   ├── test_semantic_layer.py                # MetricFlow compilation tests: 36 metrics + 5 saved queries x 2 dialects (5/5 passing)
│   └── test_sqs_parser.py                    # Unit tests for SQS, sequencer ordering & Mapping accessor (11/11 passing)
├── images/                                   # V2-V5 Draw.io diagrams (.drawio + .png) and live verification screenshots
├── scripts/
│   ├── create_raw_tables.sql                 # Redshift DDL for raw_data schema
│   ├── create_ops_audit_table.sql            # Redshift DDL for ops.pipeline_ingestion_audit
│   ├── empty_versioned_bucket.py             # Purges S3 Object Versions & DeleteMarkers before stack deletion
│   ├── export_to_csv.py                      # Extracts clean marts CSVs to exports/ via redshift-connector
│   ├── load_local_duckdb.py                  # Loads 9 Olist CSVs from data/ into local DuckDB ($0 dev/test)
│   ├── query_semantic_metrics.py             # CLI to list/explain/query MetricFlow metrics on DuckDB or Redshift
│   └── upload_to_s3.sh                       # Bash script for S3 raw data synchronization
├── Dockerfile                                # Astronomer Runtime 3.3 Dockerfile
├── Makefile                                  # Shortcuts: verify, cfn-validate, cfn-deploy, cfn-status, cfn-delete, export-data
├── .sqlfluff                                 # SQLFluff configuration (Redshift dialect + dbt Jinja builtins)
├── pyproject.toml                            # Ruff lint configuration
└── requirements.txt                          # Python dependencies (cosmos, dbt-redshift, apache-airflow-providers-amazon)
```

---

## ⚡ Quickstart Guide (CloudFormation IaC + Event-Driven Stack)

### 1. Prerequisites
* [Docker Desktop](https://www.docker.com/products/docker-desktop/) running with WSL2 backend.
* [AWS CLI v2](https://aws.amazon.com/cli/) configured (`aws configure`).
* [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli) installed.

### 2. Provision AWS Infrastructure via CloudFormation & Verify Code
```bash
git clone https://github.com/AOMINHTAM/aws-data-pipeline.git
cd aws-data-pipeline

make aws-verify
make verify
make cfn-validate
make cfn-deploy ALERT_EMAIL="your-email@example.com"
make cfn-status
```
> *Open your `ALERT_EMAIL` inbox and click **Confirm subscription** on the SNS confirmation email. See [`docs/OPERATIONS_RUNBOOK.md`](docs/OPERATIONS_RUNBOOK.md) for `DeployRedshift=true` VPC parameters, Redshift namespace role association, DLQ Redrive, and Clean-up.*

### 3. Configure `.env` & Run Airflow 3 + Cosmos
1. Create raw tables once using [`scripts/create_raw_tables.sql`](scripts/create_raw_tables.sql) (and optionally [`scripts/create_ops_audit_table.sql`](scripts/create_ops_audit_table.sql), which the DAG also creates automatically).
2. Populate `.env` (git-ignored) from `make cfn-status` Outputs:
   ```env
   DBT_REDSHIFT_PASSWORD=<your-redshift-admin-password>
   AWS_DEFAULT_REGION=us-east-1
   AWS_ACCESS_KEY_ID=<your-aws-access-key>
   AWS_SECRET_ACCESS_KEY=<your-aws-secret-key>
   S3_BUCKET_NAME=<S3RawBucketName-from-stack-outputs>
   SQS_QUEUE_NAME=<SqsMainQueueName-from-stack-outputs>
   SQS_QUEUE_URL=<SqsMainQueueUrl-from-stack-outputs>
   REDSHIFT_IAM_ROLE=<RedshiftS3ReadOnlyRoleArn-from-stack-outputs>
   AIRFLOW_CONN_AWS_DEFAULT=aws://
   ```
3. Start Airflow, unpause `ecommerce_aws_data_pipeline`, and upload Olist CSVs to `s3://$S3_BUCKET_NAME/raw/`:
   ```bash
   astro dev start
   ```
4. Export analytics marts to `exports/` and tear down test resources when finished:
   ```bash
   make export-data
   astro dev stop
   make cfn-delete   # Purges S3 versions + deletes CloudFormation stack ($0 AWS billing)
   ```

---

## 📊 Dataset Reference
* **Source:** [Brazilian E-Commerce Public Dataset by Olist (Kaggle)](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
* **Scope:** **99,441 orders**, **96,096 unique customers**, and **112,650 order items** across Brazilian marketplaces (**Sep 2016 – Oct 2018**, ~120 MB across 9 relational CSVs) &rarr; exported to 4 BI-ready Gold marts CSVs (`49.84 MB`).

---

## 👤 Author
* **Ao Minh Tâm** - [GitHub](https://github.com/AOMINHTAM) | [Portfolio Case Study](https://aominhtam-portfolio.vercel.app/projects/aws-data-pipeline.html)
* Project: *AWS E-Commerce Data Pipeline V5 (CloudFormation IaC, Fault-Tolerant Event-Driven ELT & CloudOps)*

> 📖 *Read more: [Business Case (EN)](docs/BUSINESS_CASE.md) | [Bài toán Business (VI)](docs/BUSINESS_CASE.vi.md) • [V5 Deep Dive (EN)](docs/V5_DEEP_DIVE.md) | [Giải thích chi tiết V5 (VI)](docs/V5_DEEP_DIVE.vi.md) • [Project Retrospective (EN)](docs/RETROSPECTIVE.md) | [Bản Tiếng Việt](docs/RETROSPECTIVE.vi.md) • [Operations & DR Runbook (EN)](docs/OPERATIONS_RUNBOOK.md) | [Sổ tay Vận hành (VI)](docs/OPERATIONS_RUNBOOK.vi.md).*
