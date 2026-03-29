# snowflake-cost-optimization-poc

Data Engineer POC demonstrating Snowflake warehouse cost optimisation and incremental load pipeline management -- built for Snowflake data engineering with dbt, Python, and cloud storage integration.

## What This Demonstrates

### Snowflake Warehouse Cost Optimisation (`warehouse/cost_optimizer.py`)
- **Warehouse sizing enumeration**: X-SMALL through 2X-LARGE with credit-per-hour mapping
- **Auto-suspend policy management**: AGGRESSIVE (60s), STANDARD (300s), RELAXED (600s), DISABLED
- **Query execution tracking**: execution time, queue time, bytes scanned, credits consumed
- **Credit usage period monitoring**: cost calculation, high-cost period detection
- **Optimisation recommendation engine**: OVER_PROVISIONED / UNDER_PROVISIONED / OPTIMAL classification
- **Workload-aware sizing**: reporting vs batch vs interactive workload-appropriate sizing rules

### Incremental Load Pipeline Management (`pipelines/incremental_loader.py`)
- **Load strategy enumeration**: APPEND, MERGE, OVERWRITE, UPSERT
- **Watermark-based incremental loading**: watermark column tracking, advance validation
- **Execution lifecycle management**: PENDING -> RUNNING -> SUCCESS/FAILED/SKIPPED
- **Deduplication tracking**: ROW_HASH, NATURAL_KEY, TIMESTAMP_LATEST strategies with rate calculation
- **Source system classification**: S3, Azure Blob, GCS, Fivetran, Informatica, Direct DB
- **Pipeline orchestrator**: multi-pipeline management with aggregated success rate and row count reporting

## Project Structure

```
snowflake-cost-optimization-poc/
├── warehouse/
│   └── cost_optimizer.py      # Warehouse sizing + credits + recommendations
├── pipelines/
│   └── incremental_loader.py  # Incremental load strategies + watermark tracking
├── tests/
│   ├── conftest.py             # sys.path bootstrap
│   ├── test_cost_optimizer.py  # 45 tests
│   └── test_incremental_loader.py  # 45 tests
└── README.md
```

## Running Tests

```bash
pip install pytest
pytest tests/ -v
# 90 passed
```

## Key Design Patterns

- **Credit-aware sizing**: `WarehouseConfig.is_oversized_for_reporting` detects LARGE+ warehouses on reporting workloads -- mirrors production right-sizing governance
- **Recommendation engine**: `SnowflakeWarehouseOptimizer.generate_recommendation` classifies status and suggests downsize/upsize/policy change based on queue ratio and avg execution time
- **Watermark advance guard**: `WatermarkConfig.advance` raises ValueError if new watermark is not strictly greater -- prevents duplicate loads from incorrect watermark regression
- **Execution gate**: `LoadExecution.complete` raises if status is not RUNNING -- enforces correct lifecycle transitions
