# Databricks Lakehouse — Medallion Architecture

Sample PySpark pipeline demonstrating the lakehouse patterns I build in production:
**Bronze → Silver → Gold** on **Delta Lake**, governed with **Unity Catalog**,
with CDC-style merges, schema enforcement, and data-quality gates between layers.

## Architecture
```
Sources (files / CDC / streaming)
        │
        ▼
┌──────────────┐   ┌──────────────┐   ┌──────────────┐
│   BRONZE     │──▶│   SILVER     │──▶│    GOLD      │
│ raw, append- │   │ cleansed,    │   │ dimensional  │
│ only Delta   │   │ deduped,     │   │ marts for BI │
│ + audit cols │   │ conformed    │   │ / ML         │
└──────────────┘   └──────────────┘   └──────────────┘
        Unity Catalog: catalog.schema.table, RBAC, lineage
```

## What's in here
- `src/bronze_ingest.py` — Auto Loader-style incremental ingest into Bronze Delta tables with audit columns (`_ingested_at`, `_source_file`).
- `src/silver_transform.py` — cleansing, dedupe on business keys, type casting, quarantine table for failed rows.
- `src/gold_marts.py` — dimensional mart build (fact + dimensions) with Delta `MERGE` for CDC upserts.
- `src/quality_checks.py` — reusable DQ checks (null keys, duplicates, row-count reconciliation) that fail the job on breach.
- `src/unity_catalog_setup.sql` — catalog/schema creation and least-privilege grants.
- `tests/test_transforms.py` — unit tests for transform logic with a local Spark session.

## Design decisions
- **Delta everywhere**: ACID merges, time travel for audit/replay, schema evolution controlled explicitly.
- **Idempotent loads**: every layer keyed + merged, so reruns never duplicate.
- **Quarantine, don't drop**: bad records land in a quarantine table with the failure reason.
- **Governance first**: Unity Catalog three-level namespace, group-based grants, lineage out of the box.

## Run
```bash
pip install pyspark delta-spark pytest
pytest tests/
# On Databricks: attach src/ modules to a Workflow job (Bronze → Silver → Gold tasks)
```
