# Multi-Database ETL Pipeline

A comprehensive Apache Airflow-based ETL pipeline that manages data across multiple database systems: PostgreSQL, MySQL, and Elasticsearch. This project provides robust data insertion and deletion capabilities with flexible configuration options.

## 🚀 Features

- **Multi-Database Support**: Seamlessly works with PostgreSQL, MySQL, and Elasticsearch
- **Data Insertion Pipeline**: Generates and inserts random transaction data into all databases
- **Data Deletion Pipeline**: Flexible deletion by time range or specific IDs
- **PySpark Integration**: Leverages PySpark for efficient data processing and transformations
- **Docker-Based Setup**: Complete containerized environment with Docker Compose
- **Error Resilience**: Continues processing even if one database fails
- **Comprehensive Logging**: Detailed logging for monitoring and debugging

## 📋 Prerequisites

- Docker and Docker Compose
- Python 3.11+ (for local development)
- Git

## 🛠️ Installation

1. **Clone the repository**
   ```bash
   git clone <your-repo-url>
   cd multi-db-etl-pipeline
   ```

2. **Set up environment variables** (optional)
   ```bash
   cp .env.example .env
   # Edit .env with your configuration
   ```

3. **Start the services**
   ```bash
   docker-compose up -d
   ```

4. **Access Airflow UI**
   - Open your browser and navigate to `http://localhost:8080`
   - Default credentials:
     - Username: `admin`
     - Password: `admin`

## 📁 Project Structure

```
multi-db-etl-pipeline/
├── dags/
│   ├── config.py                    # Database and ETL configuration
│   ├── multi_db_etl_pipeline.py     # Main ETL pipeline
│   ├── data_insertion_pipeline.py   # Data insertion DAG
│   ├── data_deletion_pipeline.py    # Data deletion DAG
│   └── utils/
│       ├── database_connectors.py   # Database connection utilities
│       └── spark_utils.py           # PySpark utilities
├── docker-compose.yaml              # Docker services configuration
├── requirements.txt                 # Python dependencies
├── init_db.sql                      # PostgreSQL initialization
├── init_mysql.sql                   # MySQL initialization
├── dry_run.py                       # Dry run utility
└── README.md                        # This file
```

## 🔧 Configuration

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

## 📊 Pipelines

### 1. Data Insertion Pipeline

**DAG ID**: `data_insertion_pipeline`

Generates random transaction data and inserts it into all three databases.

**Schedule**: Daily (`@daily`)

**Usage**:
```bash
# Default (500 records)
airflow dags trigger data_insertion_pipeline

# Custom number of records
airflow dags trigger data_insertion_pipeline --conf '{"num_records": 1000}'
```

**Features**:
- Generates configurable number of random transaction records
- Filters for completed transactions
- Adds processing metadata (year, month, day)
- Auto-creates tables/indexes if they don't exist

### 2. Data Deletion Pipeline

**DAG ID**: `data_deletion_pipeline`

Deletes data from all databases based on flexible criteria.

**Schedule**: Manual trigger only

**Usage**:

**Time Range Deletion**:
```bash
airflow dags trigger data_deletion_pipeline --conf '{
  "deletion_type": "time_range",
  "start_time": "2025-12-01T00:00:00",
  "end_time": "2025-12-14T23:59:59",
  "table_name": "transactions",
  "time_column": "processing_date"
}'
```

**ID-based Deletion**:
```bash
airflow dags trigger data_deletion_pipeline --conf '{
  "deletion_type": "id",
  "ids": [1, 2, 3, 4, 5],
  "table_name": "transactions",
  "id_column": "id"
}'
```

### 3. Main ETL Pipeline

**DAG ID**: `multi_db_etl_pipeline`

Original ETL pipeline with extract, transform, and load operations.

**Schedule**: Daily (`@daily`)

## 🗄️ Database Schemas

### Transactions Table (PostgreSQL & MySQL)

```sql
CREATE TABLE transactions (
    id SERIAL PRIMARY KEY,              -- Auto-increment (MySQL) / SERIAL (PostgreSQL)
    user_id INTEGER,
    email VARCHAR(255),
    amount DECIMAL(10, 2),
    transaction_date TIMESTAMP,
    status VARCHAR(50),
    processing_date TIMESTAMP,
    year INTEGER,
    month INTEGER,
    day INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### Elasticsearch Index

Documents are indexed in the index specified by `ELASTICSEARCH_INDEX` (default: `transactions_index`). The index is created automatically with appropriate mappings.

## 🔍 Monitoring

- **Airflow UI**: Access at `http://localhost:8080` to monitor DAG runs, view logs, and manage pipelines
- **Logs**: Check `./logs/` directory for detailed execution logs
- **Database Health**: All services include health checks in Docker Compose

## 🧪 Testing

Run a dry run to test transformations without writing to databases:

```bash
python dry_run.py
```

Or trigger a DAG with dry_run flag:

```bash
airflow dags trigger multi_db_etl_pipeline --conf '{"dry_run": true}'
```

## 📚 Documentation

- [Pipelines Overview](PIPELINES_OVERVIEW.md) - Comprehensive overview of all pipelines
- [Insertion Pipeline Usage](INSERTION_PIPELINE_USAGE.md) - Detailed insertion pipeline guide
- [Deletion Pipeline Usage](DELETION_PIPELINE_USAGE.md) - Detailed deletion pipeline guide

## 🛡️ Error Handling

- **Resilient Processing**: If one database fails, the pipeline continues with others
- **Comprehensive Logging**: All operations are logged for audit and debugging
- **Automatic Retries**: Configured retry logic for transient failures
- **Health Checks**: All services include health checks to ensure availability

## 🔐 Security Notes

- Default passwords are set for development. **Change them in production!**
- Use environment variables for sensitive configuration
- Elasticsearch security is disabled by default (development only)
- Consider enabling SSL/TLS for production deployments

## 🚀 Development

### Local Development Setup

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

2. Ensure all services are running:
   ```bash
   docker-compose up -d
   ```

3. Test database connections:
   ```bash
   python -c "from dags.config import DatabaseConfig; print(DatabaseConfig())"
   ```

### Adding New Pipelines

1. Create a new DAG file in `dags/`
2. Import necessary utilities from `dags/utils/`
3. Use `DatabaseConfig` for connection settings
4. Follow existing patterns for error handling and logging

## 📝 License

This project is open source and available under the MIT License.

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## 📧 Support

For issues and questions, please open an issue in the GitHub repository.

---

**Built with ❤️ using Apache Airflow, PySpark, PostgreSQL, MySQL, and Elasticsearch**
