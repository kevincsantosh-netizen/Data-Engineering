# Multi-Database ETL Pipelines Overview

## Summary

This project now includes two separate pipelines for data insertion and deletion across multiple databases:
- PostgreSQL
- MySQL (SQL DB)
- Elasticsearch

## Pipelines

### 1. Data Insertion Pipeline (`data_insertion_pipeline`)

**Purpose**: Generate random transaction data and insert into all three databases.

**Features**:
- Generates configurable number of random transaction records
- Uses PySpark for data processing
- Inserts into PostgreSQL, MySQL, and Elasticsearch
- Filters for completed transactions
- Adds processing metadata (year, month, day)
- Runs daily by default

**Schedule**: `@daily` (can be triggered manually)

**Configuration**:
- `num_records`: Number of records to generate (default: 500)

### 2. Data Deletion Pipeline (`data_deletion_pipeline`)

**Purpose**: Delete data from all three databases based on flexible criteria.

**Features**:
- **Time Range Deletion**: Delete records within a specific date/time range
- **ID-based Deletion**: Delete records by specific IDs
- Works across all three databases simultaneously
- Comprehensive error handling (continues if one database fails)
- Detailed logging and summary report

**Schedule**: Manual trigger only (`schedule_interval=None`)

**Configuration Options**:

**For Time Range Deletion**:
```json
{
  "deletion_type": "time_range",
  "start_time": "2025-12-01T00:00:00",
  "end_time": "2025-12-14T23:59:59",
  "table_name": "transactions",
  "time_column": "processing_date"
}
```

**For ID-based Deletion**:
```json
{
  "deletion_type": "id",
  "ids": [1, 2, 3, 4, 5],
  "table_name": "transactions",
  "id_column": "id"
}
```

## Database Connectors

### PostgreSQL Connector
- Full CRUD operations
- Time range deletion
- ID-based deletion
- Uses `psycopg2`

### MySQL Connector
- Full CRUD operations
- Time range deletion
- ID-based deletion
- Uses `pymysql`
- Auto-creates tables if they don't exist

### Elasticsearch Connector
- Document indexing (single and bulk)
- Time range deletion using `delete_by_query`
- ID-based deletion using bulk delete
- Uses `elasticsearch` Python client

## Configuration

All database configurations are managed in `dags/config.py` via environment variables:

### PostgreSQL
- `POSTGRES_HOST` (default: "postgres")
- `POSTGRES_PORT` (default: 5432)
- `POSTGRES_USER` (default: "postgres")
- `POSTGRES_PASSWORD` (default: "password")
- `POSTGRES_DB` (default: "airflow_etl_db")

### MySQL
- `MYSQL_HOST` (default: "mysql")
- `MYSQL_PORT` (default: 3306)
- `MYSQL_USER` (default: "root")
- `MYSQL_PASSWORD` (default: "password")
- `MYSQL_DB` (default: "etl_db")

### Elasticsearch
- `ELASTICSEARCH_HOST` (default: "elasticsearch")
- `ELASTICSEARCH_PORT` (default: 9200)
- `ELASTICSEARCH_INDEX` (default: "transactions_index")
- `ELASTICSEARCH_USER` (optional)
- `ELASTICSEARCH_PASSWORD` (optional)

## Files Created/Modified

### New Files
1. `dags/data_insertion_pipeline.py` - Insertion pipeline
2. `dags/data_deletion_pipeline.py` - Deletion pipeline
3. `init_mysql.sql` - MySQL schema initialization
4. `INSERTION_PIPELINE_USAGE.md` - Insertion pipeline documentation
5. `DELETION_PIPELINE_USAGE.md` - Deletion pipeline documentation
6. `PIPELINES_OVERVIEW.md` - This file

### Modified Files
1. `dags/config.py` - Added MySQL and enhanced Elasticsearch config
2. `dags/utils/database_connectors.py` - Added MySQL and Elasticsearch connectors, enhanced PostgreSQL
3. `dags/utils/spark_utils.py` - Added MySQL JDBC support
4. `requirements.txt` - Added `pymysql`

## Setup Requirements

### Docker Services Needed
1. **PostgreSQL** - Already configured in `docker-compose.yaml`
2. **MySQL** - Need to add to `docker-compose.yaml` if not present
3. **Elasticsearch** - Need to add to `docker-compose.yaml` if not present

### Python Dependencies
All dependencies are in `requirements.txt`. Key additions:
- `pymysql==1.1.0` for MySQL connectivity
- `elasticsearch==8.10.0` (already present)

## Usage Examples

### Insert Data
```bash
# Trigger with default settings (500 records)
airflow dags trigger data_insertion_pipeline

# Trigger with custom record count
airflow dags trigger data_insertion_pipeline --conf '{"num_records": 1000}'
```

### Delete by Time Range
```bash
airflow dags trigger data_deletion_pipeline --conf '{
  "deletion_type": "time_range",
  "start_time": "2025-12-01T00:00:00",
  "end_time": "2025-12-14T23:59:59"
}'
```

### Delete by IDs
```bash
airflow dags trigger data_deletion_pipeline --conf '{
  "deletion_type": "id",
  "ids": [1, 2, 3, 4, 5]
}'
```

## Notes

- The pipelines handle errors gracefully - if one database fails, others continue
- All operations are logged for audit purposes
- Tables/indexes are created automatically when needed
- Time formats should be in ISO 8601: `YYYY-MM-DDTHH:MM:SS`

