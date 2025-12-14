# Data Deletion Pipeline Usage Guide

## Overview
The data deletion pipeline allows you to delete data from PostgreSQL, MySQL, and Elasticsearch based on either:
- **Time Range**: Delete records within a specific time range
- **ID List**: Delete records by specific IDs

## Pipeline Name
`data_deletion_pipeline`

## Usage

### Method 1: Via Airflow UI

1. Go to Airflow UI (http://localhost:8080)
2. Find the `data_deletion_pipeline` DAG
3. Click "Trigger DAG w/ config"
4. Enter JSON configuration (see examples below)

### Method 2: Via Airflow CLI

```bash
# Time range deletion
airflow dags trigger data_deletion_pipeline \
  --conf '{
    "deletion_type": "time_range",
    "start_time": "2025-12-01T00:00:00",
    "end_time": "2025-12-14T23:59:59",
    "table_name": "transactions",
    "time_column": "processing_date"
  }'

# ID-based deletion
airflow dags trigger data_deletion_pipeline \
  --conf '{
    "deletion_type": "id",
    "ids": [1, 2, 3, 4, 5],
    "table_name": "transactions",
    "id_column": "id"
  }'
```

## Configuration Parameters

### Required Parameters

#### For Time Range Deletion:
- `deletion_type`: `"time_range"`
- `start_time`: Start datetime (ISO format: `"YYYY-MM-DDTHH:MM:SS"`)
- `end_time`: End datetime (ISO format: `"YYYY-MM-DDTHH:MM:SS"`)

#### For ID-based Deletion:
- `deletion_type`: `"id"`
- `ids`: Array of IDs to delete (e.g., `[1, 2, 3]`)

### Optional Parameters

- `table_name`: Table/index name (default: `"transactions"`)
- `time_column`: Column name for time-based deletion (default: `"processing_date"`)
- `id_column`: Column name for ID-based deletion (default: `"id"`)

## Examples

### Example 1: Delete records from last 7 days

```json
{
  "deletion_type": "time_range",
  "start_time": "2025-12-07T00:00:00",
  "end_time": "2025-12-14T23:59:59",
  "table_name": "transactions",
  "time_column": "processing_date"
}
```

### Example 2: Delete specific records by ID

```json
{
  "deletion_type": "id",
  "ids": [101, 102, 103, 104, 105],
  "table_name": "transactions",
  "id_column": "id"
}
```

### Example 3: Delete records from custom table

```json
{
  "deletion_type": "time_range",
  "start_time": "2025-01-01T00:00:00",
  "end_time": "2025-01-31T23:59:59",
  "table_name": "old_transactions",
  "time_column": "created_at"
}
```

## Supported Databases

The pipeline automatically deletes from all three databases:
1. **PostgreSQL** (configured via `POSTGRES_*` env vars)
2. **MySQL** (configured via `MYSQL_*` env vars)
3. **Elasticsearch** (configured via `ELASTICSEARCH_*` env vars)

## Notes

- The pipeline is **manual trigger only** (no schedule)
- All deletions are logged for audit purposes
- If deletion fails for one database, the pipeline continues with others
- Time formats should be in ISO 8601 format: `YYYY-MM-DDTHH:MM:SS`
- For Elasticsearch, IDs are treated as strings

## Error Handling

The pipeline will attempt to delete from all databases even if one fails. Check the logs for detailed information about which deletions succeeded or failed.

