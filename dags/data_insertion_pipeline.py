from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import logging
import random
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType
from pyspark.sql.functions import col, current_timestamp, year as spark_year, month as spark_month, dayofmonth as spark_day

from config import DatabaseConfig, ETLConfig
from utils.spark_utils import SparkSessionManager, DataFrameUtils
from utils.database_connectors import PostgreSQLConnector, MySQLConnector, ElasticsearchConnector

logger = logging.getLogger(__name__)

# Initialize configurations
db_config = DatabaseConfig()
etl_config = ETLConfig()

default_args = {
    'owner': 'data-engineer',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2025, 1, 1),
}

dag = DAG(
    'data_insertion_pipeline',
    default_args=default_args,
    description='Pipeline to insert random transaction data into PostgreSQL, MySQL, and Elasticsearch',
    schedule_interval='@daily',
    catchup=False,
)

def generate_and_insert_data(**context):
    """Generate random transaction data and insert into all databases"""
    spark = None
    try:
        # Get number of records from config or default
        num_records = context.get('dag_run', {}).conf.get('num_records', 500) if context else 500
        
        logger.info("=" * 80)
        logger.info(f"🔄 Starting Data Insertion Pipeline - Generating {num_records} records")
        logger.info("=" * 80)
        
        # Initialize Spark session
        spark = SparkSessionManager.get_session(
            app_name="DataInsertionPipeline",
            master=db_config.SPARK_MASTER
        )
        logger.info("✅ Spark session initialized")
        
        # Generate fake transaction data
        user_ids = list(range(1, 101))
        data = []
        
        for _ in range(num_records):
            user_id = random.choice(user_ids)
            email = f"user_{user_id}@example.com"
            amount = round(random.uniform(10, 1000), 2)
            transaction_date = datetime.now() - timedelta(days=random.randint(0, 365))
            status = "COMPLETED" if random.random() > 0.1 else "FAILED"
            
            data.append({
                'user_id': user_id,
                'email': email,
                'amount': amount,
                'transaction_date': transaction_date,
                'status': status
            })
        
        # Create DataFrame
        df = spark.createDataFrame(data)
        logger.info(f"✅ Created DataFrame with {df.count()} records")
        
        # Transform: Filter completed transactions if configured
        if etl_config.ONLY_COMPLETED_TRANSACTIONS:
            df = df.filter(col("status") == "COMPLETED")
            logger.info(f"✅ After status filter: {df.count()} records")
        
        # Add processing columns
        df_final = df \
            .withColumn("processing_date", current_timestamp()) \
            .withColumn("year", spark_year(current_timestamp()).cast(IntegerType())) \
            .withColumn("month", spark_month(current_timestamp()).cast(IntegerType())) \
            .withColumn("day", spark_day(current_timestamp()).cast(IntegerType()))
        
        # Select columns in correct order
        df_to_load = df_final.select(
            col("user_id"),
            col("email"),
            col("amount"),
            col("transaction_date"),
            col("status"),
            col("processing_date"),
            col("year"),
            col("month"),
            col("day")
        )
        
        total_records = df_to_load.count()
        logger.info(f"📊 Total records to insert: {total_records}")
        
        # 1. Insert into PostgreSQL
        logger.info("\n" + "=" * 80)
        logger.info("📤 Inserting into PostgreSQL...")
        logger.info("=" * 80)
        try:
            jdbc_url = f"jdbc:postgresql://{db_config.POSTGRES_HOST}:{db_config.POSTGRES_PORT}/airflow"
            jdbc_properties = {
                "user": "airflow",
                "password": "airflow",
                "driver": "org.postgresql.Driver"
            }
            DataFrameUtils.write_to_postgres(
                spark=spark,
                df=df_to_load,
                jdbc_url=jdbc_url,
                table="transactions",
                properties=jdbc_properties,
                mode="append"
            )
            logger.info("✅ PostgreSQL insertion completed")
        except Exception as e:
            logger.warning(f"⚠️ PostgreSQL insertion failed: {str(e)}")
        
        # 2. Insert into MySQL
        logger.info("\n" + "=" * 80)
        logger.info("📤 Inserting into MySQL...")
        logger.info("=" * 80)
        try:
            # Convert DataFrame to list of dicts for MySQL
            records = df_to_load.collect()
            mysql_conn = MySQLConnector(
                host=db_config.MYSQL_HOST,
                port=db_config.MYSQL_PORT,
                user=db_config.MYSQL_USER,
                password=db_config.MYSQL_PASSWORD,
                database=db_config.MYSQL_DB
            )
            mysql_conn.connect()
            
            # Create table if not exists
            mysql_conn.execute_update("""
                CREATE TABLE IF NOT EXISTS transactions (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    user_id INT NOT NULL,
                    email VARCHAR(255) NOT NULL,
                    amount DECIMAL(10, 2) NOT NULL,
                    transaction_date DATETIME NOT NULL,
                    status VARCHAR(50) NOT NULL,
                    processing_date DATETIME NOT NULL,
                    year INT,
                    month INT,
                    day INT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    INDEX idx_user_id (user_id),
                    INDEX idx_transaction_date (transaction_date),
                    INDEX idx_processing_date (processing_date)
                )
            """)
            
            # Insert records
            inserted = 0
            for record in records:
                mysql_conn.execute_update("""
                    INSERT INTO transactions 
                    (user_id, email, amount, transaction_date, status, processing_date, year, month, day)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    record.user_id, record.email, record.amount, record.transaction_date,
                    record.status, record.processing_date, record.year, record.month, record.day
                ))
                inserted += 1
            
            mysql_conn.disconnect()
            logger.info(f"✅ MySQL insertion completed: {inserted} records")
        except Exception as e:
            logger.warning(f"⚠️ MySQL insertion failed: {str(e)}")
        
        # 3. Insert into Elasticsearch
        logger.info("\n" + "=" * 80)
        logger.info("📤 Inserting into Elasticsearch...")
        logger.info("=" * 80)
        try:
            es_conn = ElasticsearchConnector(
                host=db_config.ELASTICSEARCH_HOST,
                port=db_config.ELASTICSEARCH_PORT,
                user=db_config.ELASTICSEARCH_USER,
                password=db_config.ELASTICSEARCH_PASSWORD
            )
            es_conn.connect()
            
            # Convert records to dict format for Elasticsearch
            es_documents = []
            for record in records:
                doc = {
                    "user_id": record.user_id,
                    "email": record.email,
                    "amount": float(record.amount),
                    "transaction_date": record.transaction_date.isoformat(),
                    "status": record.status,
                    "processing_date": record.processing_date.isoformat() if hasattr(record.processing_date, 'isoformat') else str(record.processing_date),
                    "year": record.year,
                    "month": record.month,
                    "day": record.day
                }
                es_documents.append(doc)
            
            # Bulk index
            result = es_conn.bulk_index(
                index=db_config.ELASTICSEARCH_INDEX,
                documents=es_documents
            )
            logger.info(f"✅ Elasticsearch insertion completed: {result['success']} documents indexed")
        except Exception as e:
            logger.warning(f"⚠️ Elasticsearch insertion failed: {str(e)}")
        
        logger.info("\n" + "=" * 80)
        logger.info("✅ Data Insertion Pipeline Completed Successfully!")
        logger.info("=" * 80)
        
    except Exception as e:
        logger.error(f"❌ Error: {str(e)}", exc_info=True)
        raise
    finally:
        if spark:
            SparkSessionManager.stop_session()
            logger.info("✅ Spark session stopped")

task_insert = PythonOperator(
    task_id='insert_data_to_all_databases',
    python_callable=generate_and_insert_data,
    dag=dag,
)

