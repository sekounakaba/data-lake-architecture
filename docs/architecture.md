# Data Lake Architecture — Detailed Documentation

## Table of Contents

1. [Overview](#overview)
2. [Architecture Principles](#architecture-principles)
3. [Multi-Zone Design](#multi-zone-design)
4. [Data Flow](#data-flow)
5. [Technology Stack Details](#technology-stack-details)
6. [Security & Governance](#security--governance)
7. [Scalability & Performance](#scalability--performance)
8. [Operations & Monitoring](#operations--monitoring)
9. [Cost Optimization](#cost-optimization)
10. [Disaster Recovery](#disaster-recovery)

---

## Overview

This data lake architecture implements a **multi-zone pattern** on AWS, designed for enterprise-scale data processing with strong governance, automation, and cost control. The system processes data from multiple sources through a medallion architecture (Bronze/Silver/Gold equivalent: Raw/Curated/Analytics).

### Key Design Goals

- **Scalability**: Handle petabyte-scale data with serverless and distributed processing
- **Governance**: End-to-end data lineage, cataloging, and quality enforcement
- **Cost Efficiency**: Right-size compute, optimize storage tiers, minimize query costs
- **Reliability**: Automated quality checks, monitoring, and error handling
- **Simplicity**: Infrastructure as Code, self-documenting models, reproducible deployments

---

## Architecture Principles

### 1. Zone-Based Data Organization

Data flows through three distinct zones, each with its own quality, format, and access requirements:

| Zone | Format | Quality | Access | Update Frequency |
|------|--------|---------|--------|-----------------|
| **Raw** | JSON, CSV, Avro (source format) | As-is | Data Engineering team | Real-time / Near real-time |
| **Curated** | Parquet / Delta Lake | Cleansed, validated, deduplicated | Data Engineering + Analytics | Daily / Event-driven |
| **Analytics** | Parquet / Delta Lake | Business-ready, aggregated | All authorized users | Daily / On-demand |

### 2. Schema-on-Read in Raw, Schema-on-Write in Curated

- **Raw Zone**: Preserves source system format. Schema evolution handled via Glue Schema Registry or crawler.
- **Curated Zone**: Strong typing, schema enforcement, partition optimization.
- **Analytics Zone**: Optimized for read patterns — denormalized facts, star schema dimensions.

### 3. Immutable Raw Data

Raw data is never modified. All transformations produce new data in the curated and analytics zones. This enables:

- Complete reproducibility of any analytical result
- Regulatory compliance (data retention policies)
- Audit trail and data lineage

### 4. Decoupled Compute and Storage

- **Storage**: S3 with lifecycle policies, versioning, and cross-region replication
- **Compute**: Glue (ETL), Athena (ad-hoc queries), dbt (transformations), Spark (advanced processing)

---

## Multi-Zone Design

### Raw Zone (Landing)

```
s3://data-lake-{env}-{account}-raw/
├── events/
│   ├── year=2024/month=01/day=15/
│   │   ├── events-2024-01-15-001.json.gz
│   │   └── events-2024-01-15-002.json.gz
│   └── ...
├── orders/
│   ├── year=2024/month=01/day=15/
│   │   └── orders-2024-01-15.csv
│   └── ...
├── customers/
│   └── ...
└── logs/
    └── ...
```

- **Format**: Source-native (JSON, CSV, Avro)
- **Compression**: gzip for text formats
- **Lifecycle**: Standard → IA (30d) → Glacier (180d)
- **Access**: Write-only for ingestion pipelines, read for Glue crawlers

### Curated Zone (Silver)

```
s3://data-lake-{env}-{account}-curated/
├── customers/
│   ├── year=2024/month=01/day=15/
│   │   └── part-00000-xxxx.snappy.parquet
│   └── _delta_log/
├── orders/
│   └── ...
├── products/
│   └── ...
└── _quarantine/
    └── customers/
        └── ... (failed quality records)
```

- **Format**: Parquet with Snappy compression + Delta Lake transaction log
- **Partitioning**: `year/month/day` based on ingestion timestamp
- **Schema**: Enforced, typed, documented in Glue Data Catalog
- **Quarantine**: Records failing quality checks are isolated

### Analytics Zone (Gold)

```
s3://data-lake-{env}-{account}-analytics/
├── fct_orders_enriched/
│   ├── order_year=2024/order_month=01/year=2024/month=01/day=15/
│   │   └── part-00000.snappy.parquet
│   └── ...
├── dim_customers/
│   ├── year=2024/month=01/day=15/
│   │   └── part-00000.snappy.parquet
│   └── ...
├── daily_revenue_summary/
│   └── ...
└── snapshots/
    └── ...
```

- **Format**: Parquet with Snappy compression
- **Schema**: Star schema (facts + dimensions), denormalized for BI
- **Partitioning**: Business-relevant (order_year/order_month + ingestion year/month/day)
- **Optimization**: Column pruning, predicate pushdown, Bloom filters

---

## Data Flow

### Ingestion Pipeline

```
Sources → Kinesis/S3 Events → Raw Zone (S3)
                                ↓
                          Glue Crawler → Data Catalog
                                ↓
                      Glue Ingestion Job (Spark)
                                ↓
                    Schema Validation + Cleansing
                                ↓
                    Quality Check → Quarantine (if failed)
                                ↓
                    Curated Zone (Parquet + Delta Lake)
```

### Transformation Pipeline

```
Curated Zone → dbt Models (Athena) → Staging Views
                                        ↓
                              Business Logic (joins, aggregations)
                                        ↓
                                    Mart Tables
                                        ↓
                              Analytics Zone (Parquet)
                                        ↓
                              Consumption (Athena, QuickSight, BI tools)
```

### Workflow Orchestration

```
Glue Workflow
├── Trigger: ON_DEMAND / Schedule (cron)
│   ├── Step 1: Ingestion Job
│   │   ├── Read raw data
│   │   ├── Validate schema
│   │   ├── Cleanse & deduplicate
│   │   ├── Quality checks
│   │   └── Write curated (Parquet)
│   │
│   ├── Step 2: Transformation Job (conditional: Step 1 SUCCEEDED)
│   │   ├── Read curated data
│   │   ├── Join & enrich
│   │   ├── Aggregate metrics
│   │   └── Write analytics (Parquet)
│   │
│   └── Step 3: dbt Run (triggered by Step 2 completion)
│       ├── dbt run --models staging
│       ├── dbt run --models marts
│       └── dbt test
```

---

## Technology Stack Details

### AWS Glue

- **Version**: 4.0 (Spark 3.3, Python 3.10)
- **Worker Type**: G.1X (4 vCPU, 16 GB RAM) — adjustable per workload
- **Workers**: 5 (default), scales up to 100 for large workloads
- **Jobs**: PySpark scripts with DynamicFrame and DataFrame APIs
- **Crawlers**: Automatic schema discovery for the raw zone

### Amazon Athena

- **Engine**: Athena v3 (Trino-based)
- **Workgroup**: Isolated workgroup with encryption and query result limits
- **Dialect**: Trino SQL with ANSI SQL compatibility
- **Optimization**: Partition projection, column projection, result caching

### dbt (data build tool)

- **Version**: >= 1.7.0
- **Adapter**: dbt-athena-community
- **Models**: Staging (views) → Marts (incremental tables)
- **Tests**: Schema tests (unique, not_null, accepted_values, relationships)
- **Documentation**: Auto-generated from model descriptions and column comments

### Delta Lake

- **Version**: 2.4.0 (Spark 3.x compatible)
- **Features**: ACID transactions, time travel, MERGE/UPSERT support, schema evolution
- **Integration**: Loaded as extra JAR in Glue jobs

### Terraform

- **Version**: >= 1.5.0
- **Backend**: S3 + DynamoDB for state locking
- **Modules**: Single-module design, extensible to multi-module architecture
- **Providers**: AWS (>= 5.30)

---

## Security & Governance

### Encryption

| Layer | Encryption | Key Management |
|-------|-----------|----------------|
| S3 at-rest | SSE-KMS (AES-256) | Customer-managed KMS key with rotation |
| S3 in-transit | TLS 1.2+ | AWS-managed certificates |
| Glue Data Catalog | — | Inherited from S3 encryption |
| Athena query results | SSE-KMS | Same KMS key |
| CloudWatch Logs | KMS | Same KMS key |

### Access Control

- **IAM Roles**: Least-privilege roles for Glue, Athena, and custom scripts
- **S3 Bucket Policies**: Block all public access, enforce KMS encryption
- **Athena Workgroup**: Enforced workgroup settings, query timeout limits
- **Glue Resource Policies**: Database/table-level permissions

### Data Quality Framework

```
Level 1: Schema Validation (Glue job)     — Types, required fields
Level 2: Content Validation (Glue job)    — Null rates, value ranges, formats
Level 3: Business Rules (dbt tests)       — Referential integrity, uniqueness
Level 4: Anomaly Detection (Python)       — Volume checks, freshness, drift
```

### Data Catalog Governance

- **Automated Crawlers**: Schema discovery for raw zone
- **Custom Updater**: Partition management, property enforcement
- **Table Documentation**: Descriptions, column comments, classifications
- **Lineage Tracking**: Source → Curated → Analytics mapping

---

## Scalability & Performance

### Storage Optimization

- **Partitioning**: Date-based (year/month/day) for efficient partition pruning
- **Compression**: Snappy for analytics (speed), gzip for archival (ratio)
- **File Sizing**: Target 256MB–1GB per file (optimal for S3 + Athena)
- **Columnar Format**: Parquet enables column pruning and predicate pushdown

### Query Optimization

- **Partition Projection**: Eliminates S3 list operations for known partitions
- **Athena Result Caching**: Reuse results for repeated queries
- **Workgroup Isolation**: Separate workgroups prevent resource contention
- **Materialized Views**: Pre-computed aggregations for frequent queries

### Compute Scaling

- **Glue DPU Scaling**: Adjust workers (2–100) based on data volume
- **Athena Auto-scaling**: Configure maximum capacity per workgroup
- **dbt Concurrency**: Configure thread count per environment (4/8/16)

---

## Operations & Monitoring

### CloudWatch Dashboards

1. **Glue Job Metrics**: DPU hours, execution time, error counts
2. **S3 Bucket Metrics**: Bucket sizes, object counts, request latency
3. **Athena Query Metrics**: Execution time, data scanned, query count
4. **Data Quality**: Check pass/fail rates, null percentages, volume trends

### Alerts

| Alert | Metric | Threshold | Action |
|-------|--------|-----------|--------|
| Glue Job Failure | errorCount > 0 | Immediate | SNS notification |
| DPU Budget | DPUHours (daily) | 50 | SNS notification |
| Raw Bucket Size | BucketSizeBytes | 500 GB | SNS notification |
| Data Freshness | hours_since_ingestion | 48h | SNS notification |
| Quality Gate | critical_failures | > 0 | Block downstream |

### Log Management

- **Glue Job Logs**: CloudWatch Logs with 30-day retention
- **Athena Query Logs**: Workgroup query logging enabled
- **Centralized**: All logs ship to the same CloudWatch Log Group hierarchy

---

## Cost Optimization

| Area | Strategy | Estimated Savings |
|------|----------|-------------------|
| S3 Storage | Lifecycle policies (IA, Glacier) | 40–60% vs Standard |
| S3 Storage | Intelligent-Tiering for unknown access patterns | 20–30% |
| Athena | Partition pruning, column projection | 50–80% data scanned |
| Glue | Right-size workers, use G.025X for light jobs | 30–50% compute cost |
| Glue | Use job bookmarks to skip unchanged data | Up to 90% for incremental |
| KMS | Single key for all data lake buckets | Simplified key management |

---

## Disaster Recovery

| Component | RPO | RTO | Strategy |
|-----------|-----|-----|----------|
| S3 Buckets | 0 (versioning) | Minutes | Cross-region replication |
| Glue Catalog | Minutes | Minutes | Resource Link + crawler rebuild |
| Terraform State | Minutes | Minutes | S3 state backend + DynamoDB lock |
| CloudWatch Dashboards | N/A | Minutes | Terraform-managed, reproducible |
| dbt Models | N/A | Minutes | Git-managed, dbt docs generate |
