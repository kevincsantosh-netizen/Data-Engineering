# Data Insertion Pipeline Usage Guide

## Overview
The data insertion pipeline generates random transaction data and inserts it into:
- PostgreSQL
- MySQL
- Elasticsearch

## Pipeline Name
`data_insertion_pipeline`

## Default Behavior

- **Schedule**: Daily (`@daily`)
- **Default Records**: 500 transactions
- **Filters**: Only "COMPLETED" transactions are inserted (configurable)

## Usage

### Method 1: Automatic (Scheduled)
The pipeline runs automatically every day at midnight (UTC).

### Method 2: Manual Trigger via Airflow UI
1. Go to Airflow UI (http://localhost:8080)
2. Find the `data_insertion_pipeline` DAG
3. Click "Trigger DAG w/ config"
4. Optionally provide custom configuration:

```json
{
  "num_records": 1000
}
```

### Method 3: Via Airflow CLI

```bash
# Default (500 records)
airflow dags trigger data_insertion_pipeline

# Custom number of records
airflow dags trigger data_insertion_pipeline \
  --conf '{"num_records": 1000}'
```

## Configuration Parameters

### Optional Parameters

- `num_records`: Number of transaction records to generate (default: `500`)

## Data Generated

Each record contains:
- `user_id`: Random user ID (1-100)
- `email`: Generated email (user_{user_id}@example.com)
- `amount`: Random amount between $10-$1000
- `transaction_date`: Random date within last 365 days
- `status`: "COMPLETED" or "FAILED" (90% completed)
- `processing_date`: Current timestamp
- `year`, `month`, `day`: Current date components

## Database Schemas

### PostgreSQL & MySQL
The pipeline inserts into the `transactions` table with the following structure:
- `id`: Auto-increment primary key (MySQL) / SERIAL (PostgreSQL)
- `user_id`: Integer
- `email`: VARCHAR(255)
- `amount`: DECIMAL(10, 2)
- `transaction_date`: DATETIME/TIMESTAMP
- `status`: VARCHAR(50)
- `processing_date`: DATETIME/TIMESTAMP
- `year`, `month`, `day`: Integer
- `created_at`: Auto-generated timestamp

### Elasticsearch
Documents are indexed in the index specified by `ELASTICSEARCH_INDEX` (default: `transactions_index`).

## Notes

- The pipeline uses PySpark for data generation and transformations
- If insertion fails for one database, the pipeline continues with others
- All operations are logged for monitoring
- Tables are created automatically in MySQL if they don't exist
- Elasticsearch index is created automatically if it doesn't exist

## Error Handling

The pipeline will attempt to insert into all databases even if one fails. Check the logs for detailed information about which insertions succeeded or failed.

