---
exam_version: "2026-10-09"
status: active
tags: [databricks, de-pro, blueprint, index]
---

# Exam Blueprint Index

> [!abstract] Exam Metadata (Oct 9, 2026 Blueprint)
> - **Format:** 60 scored multiple-choice questions (+ possible unscored questions)
> - **Time Limit:** 120 minutes | **Test Aides:** None | **Validity:** 2 years
> - **Structure:** 9 domains mapped below to 5 topic-based, single-source-of-truth folders ordered by exam weight.

## Domain Progress Overview

| Domain Folder | Exam Sections Covered | Notes & Status |
| :--- | :--- | :--- |
| **01 - Pipelines & Ingestion** | S1 (core), S2, S3 expectations | [[01 - Lakeflow Declarative Pipelines]] (`complete`) · [[02 - Structured Streaming]] (`complete`) · [[03 - Auto Loader]] (`complete`) · [[04 - Lakeflow Connect, Sharing & Federation]] (`complete`) |
| **02 - Optimization, SQL & Modeling** | S5 (15%), S3 (12%), S9 (5%), S1 UDFs | [[01 - Delta Optimization, Caching & Query Profile]] (`complete`) · [[02 - Batch Delta, Advanced SQL & VARIANT]] (`complete`) · [[03 - UDFs & AI Functions]] (`complete`) · [[04 - Data Modeling & Metric Views]] (`complete`) |
| **03 - Jobs, Compute & CI-CD** | S1 (DABs/Jobs/Compute/Test), S8 (10%) | [[01 - Declarative Automation Bundles & CI-CD]] (`complete`) · [[02 - Lakeflow Jobs & Compute Config]] (`complete`) · [[03 - Testing & Debugging]] (`complete`) |
| **04 - Governance, Security & Compliance** | S6 (8%), S7 (5%) | [[01 - Access Control & Permission Inheritance]] (`complete`) · [[02 - ABAC, PII Masking, Tags & GDPR]] (`complete`) |
| **05 - Observability & Interfaces** | S4 (10%), cross-cutting S1/S8 | [[01 - System Tables]] (`complete`) · [[02 - Lakehouse Alerts & Event Logs]] (`complete`) · [[03 - Databricks CLI]] (`complete`) · [[04 - Databricks REST API & SDK]] (`complete`) |

---

## Section 1: Developing Code for Data Processing using Python and SQL (23%)

- [ ] Implement scalable Python project structures for Declarative Automation Bundles (formerly Databricks Asset Bundles / DABs) to support modular development and CI/CD integration. → [[01 - Declarative Automation Bundles & CI-CD]]
- [ ] Apply troubleshooting techniques to dependency conflicts and installation failures for external libraries (PyPI, local wheels, source archives) across serverless, pipeline, and bundle-deployed environments. → [[02 - Lakeflow Jobs & Compute Config]]
- [ ] Develop User-Defined Functions (UDFs) using Pandas, Python, and SQL, including Unity Catalog functions for the given constraints. → [[03 - UDFs & AI Functions]]
- [ ] Create production-ready data pipelines for streaming data using Lakeflow Pipelines and Auto Loader. → [[01 - Lakeflow Declarative Pipelines]], [[03 - Auto Loader]]
- [ ] Create and automate ETL workloads using Lakeflow Jobs via the UI, API, and CLI. → [[02 - Lakeflow Jobs & Compute Config]], [[03 - Databricks CLI]], [[04 - Databricks REST API & SDK]]
- [ ] Choose between a streaming table and a materialized view for a given latency, cost, and refresh requirement. → [[01 - Lakeflow Declarative Pipelines]]
- [ ] Implement CDC pipelines using AUTO CDC APIs (formerly APPLY CHANGES) in Lakeflow Pipelines, including SCD Type 1 and Type 2 via `stored_as_scd_type`. → [[01 - Lakeflow Declarative Pipelines]]
- [ ] Choose between Spark Structured Streaming and Apache Spark Declarative Pipelines for scalable ETL given operational constraints. → [[02 - Structured Streaming]], [[01 - Lakeflow Declarative Pipelines]]
- [ ] Create Lakeflow Jobs that use control-flow operators such as If/Else conditions and For Each loops. → [[02 - Lakeflow Jobs & Compute Config]]
- [ ] Choose appropriate compute and configuration for environments and dependencies — including serverless compute (serverless environments, dependency management, performance mode), high-memory notebook tasks, and auto-optimization settings (e.g., disallowing retries). → [[02 - Lakeflow Jobs & Compute Config]]
- [ ] Develop unit and integration tests using `assertDataFrameEqual`, `assertSchemaEqual`, `DataFrame.transform`, and testing frameworks to ensure code correctness. → [[03 - Testing & Debugging]]
- [ ] Apply Structured Streaming stateful-processing semantics, including watermarks, output modes, `foreachBatch`, and checkpoints for fault-tolerant exactly-once state recovery. → [[02 - Structured Streaming]]

## Section 2: Data Ingestion & Acquisition (12%)

- [ ] Develop data ingestion pipelines to ingest a variety of data formats, including Delta Lake, Parquet, JSON, Iceberg, CSV, and Binary from diverse sources such as message buses (Kafka, Kinesis, Pub/Sub) and cloud storage. → [[03 - Auto Loader]], [[02 - Structured Streaming]], [[04 - Lakeflow Connect, Sharing & Federation]]
- [ ] Configure incremental CDC pipelines using Lakeflow Pipelines with Delta or Iceberg as the target table format. → [[01 - Lakeflow Declarative Pipelines]]
- [ ] Configure CDC ingestion pipelines from relational database sources, including SQL Server, MySQL, and PostgreSQL, using Lakeflow Connect. → [[04 - Lakeflow Connect, Sharing & Federation]]
- [ ] Implement OpenSharing (D2D and Databricks-to-Open) and Clean Rooms for privacy-preserving collaboration. → [[04 - Lakeflow Connect, Sharing & Federation]], [[01 - Access Control & Permission Inheritance]]
- [ ] Configure Lakehouse Federation with governance across supported source systems, applying UC permissions and connection-level credentials. → [[04 - Lakeflow Connect, Sharing & Federation]], [[01 - Access Control & Permission Inheritance]]

## Section 3: Data Manipulation (12%)

- [ ] Apply advanced data transformations, including window functions, joins, and aggregations, using Spark SQL and PySpark to process large datasets. → [[02 - Batch Delta, Advanced SQL & VARIANT]]
- [ ] Develop a model and query semi-structured data using the `VARIANT` data type and related functions (e.g., `parse_json`, `variant_get`). → [[02 - Batch Delta, Advanced SQL & VARIANT]]
- [ ] Apply AI functions, including `ai_query`, to perform model inference within data pipelines for enrichment and classification tasks. → [[03 - UDFs & AI Functions]]
- [ ] Implement data quality expectations in Lakeflow Pipelines to quarantine, drop, or fail on bad records. → [[01 - Lakeflow Declarative Pipelines]]

## Section 4: Monitoring and Alerting (10%)

- [ ] Use Databricks system tables (`billing`, `compute`, `access`, `lakeflow`) for cost analysis, auditing, and workload monitoring. → [[01 - System Tables]]
- [ ] Use Databricks REST APIs / CLI and SDK for monitoring and analyzing jobs and pipelines. → [[03 - Databricks CLI]], [[04 - Databricks REST API & SDK]]
- [ ] Use Pipeline event logs to monitor pipeline health and data quality. → [[02 - Lakehouse Alerts & Event Logs]], [[01 - System Tables]]
- [ ] Use Databricks Lakehouse alerts to monitor governed business metrics, data quality and anomaly signals, usage and cost, SQL warehouse/query health, audit and security events, AI agent quality, and Lakeflow Job branching. → [[02 - Lakehouse Alerts & Event Logs]]
- [ ] Use Lakeflow Jobs UI and Jobs API to monitor job status and performance metrics. → [[02 - Lakehouse Alerts & Event Logs]], [[04 - Databricks REST API & SDK]]

## Section 5: Cost & Performance Optimization (15%)

- [ ] Explain how Unity Catalog managed tables, Predictive Optimization, and Liquid Clustering reduce operational and maintenance overhead for a given workload. → [[01 - Delta Optimization, Caching & Query Profile]]
- [ ] Choose the appropriate Delta optimization technique (deletion vectors, Liquid Clustering, `CLUSTER BY AUTO`) for a given table access pattern. → [[01 - Delta Optimization, Caching & Query Profile]]
- [ ] Understand how caching (Delta cache) improves query performance for repeated reads of the same data. → [[01 - Delta Optimization, Caching & Query Profile]]
- [ ] Apply Change Data Feed (CDF) to expose row-level changes (updates/deletes) for efficient incremental downstream processing. → [[01 - Delta Optimization, Caching & Query Profile]], [[02 - Structured Streaming]]
- [ ] Use the query profile to identify performance bottlenecks, such as data-skipping inefficiencies, join strategies, and shuffle operations. → [[01 - Delta Optimization, Caching & Query Profile]], [[03 - Testing & Debugging]]
- [ ] Compare Liquid Clustering vs partitioning/ZORDER for a given table size and query pattern. → [[01 - Delta Optimization, Caching & Query Profile]]

## Section 6: Ensuring Data Security and Compliance (8%)

- [ ] Apply least-privilege access control lists (ACLs) to secure Unity Catalog securable objects and workspace resources. → [[01 - Access Control & Permission Inheritance]]
- [ ] Apply attribute-based access control (ABAC) policies with governed tags to enforce row filters and column masks at scale. → [[02 - ABAC, PII Masking, Tags & GDPR]], [[01 - Access Control & Permission Inheritance]]
- [ ] Apply anonymization and pseudonymization methods — such as hashing, tokenization, suppression, and generalization — to confidential data (e.g., using column masks and related Unity Catalog features). → [[02 - ABAC, PII Masking, Tags & GDPR]]
- [ ] Implement a compliant data pipeline that enforces PII detection and masking controls across batch and streaming workloads using Unity Catalog features. → [[02 - ABAC, PII Masking, Tags & GDPR]]
- [ ] Implement a data purging strategy that satisfies data retention and deletion policies (e.g., GDPR right-to-erasure, GDPR right-to-be-forgotten deletion) using Delta Lake and Unity Catalog features. → [[02 - ABAC, PII Masking, Tags & GDPR]]

## Section 7: Data Governance (5%)

- [ ] Demonstrate understanding of Unity Catalog tags and comments as mechanisms for adding metadata to securable objects to improve data discoverability. → [[02 - ABAC, PII Masking, Tags & GDPR]]
- [ ] Demonstrate understanding of the Unity Catalog permission inheritance model as a mechanism for managing access control across catalogs, schemas, and objects. → [[01 - Access Control & Permission Inheritance]]

## Section 8: Debugging and Deploying (10%)

- [ ] Identify pertinent diagnostic information using Spark UI, cluster logs, system tables, and query profiles to troubleshoot errors. → [[03 - Testing & Debugging]], [[01 - System Tables]]
- [ ] Analyze the errors and remediate the failed job runs with job repairs and parameter overrides. → [[02 - Lakeflow Jobs & Compute Config]], [[03 - Databricks CLI]], [[04 - Databricks REST API & SDK]]
- [ ] Deploy Databricks resources using Declarative Automation Bundles (formerly Databricks Asset Bundles). → [[01 - Declarative Automation Bundles & CI-CD]], [[03 - Databricks CLI]]
- [ ] Configure Git-based CI/CD workflows using Databricks Git folders (formerly Repos) to deploy notebooks and code. → [[01 - Declarative Automation Bundles & CI-CD]]

## Section 9: Data Modeling (5%)

- [ ] Design scalable Delta/Iceberg table layouts for large data assets by mapping partitioning to data grain, aligning clustering to relationship access patterns, and maintaining balanced file sizes through compaction. → [[04 - Data Modeling & Metric Views]], [[01 - Delta Optimization, Caching & Query Profile]]
- [ ] Design dimensional models for analytical workloads, leveraging Materialized Views for pre-computed aggregation and Unity Catalog Metric Views for governed, reusable metric definitions, to ensure efficient querying and aggregation. → [[04 - Data Modeling & Metric Views]]

## Study Resources

- Official Blueprint PDF: `Databricks-Certified-Data-Engineer-Professional-Exam-Guide-9-Oct-2026.pdf` (vault root)
- [Databricks Data Engineer Professional 2026 practice exam review (YouTube)](https://www.youtube.com/watch?v=q4D3o1Ejro8)
- [Databricks Official Documentation](https://docs.databricks.com/)
