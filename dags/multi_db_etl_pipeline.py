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
    'multi_db_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline with multi-database insertion and deletion policy using PySpark',
    schedule_interval='@daily',
    catchup=False,
)

def extract_transform_load_data(dry_run=False, **context):
    """Extract, transform, and load data to PostgreSQL using PySpark
    
    Args:
        dry_run: If True, perform all transformations but skip database writes
        **context: Airflow context (optional)
    """
    spark = None
    try:
        # Determine if this is a dry run
        # Check parameter, then context, then default to False
        if dry_run:
            is_dry_run = True
        elif context and context.get('dag_run') and context['dag_run'].conf:
            is_dry_run = context['dag_run'].conf.get('dry_run', False)
        else:
            is_dry_run = False
        
        if is_dry_run:
            logger.info("🔍 DRY RUN MODE: Will perform transformations but skip database writes")
        # Initialize Spark session
        spark = SparkSessionManager.get_session(
            app_name=db_config.SPARK_APP_NAME,
            master=db_config.SPARK_MASTER
        )
        logger.info("✅ Spark session initialized")
        
        # Generate fake transaction data using Spark
        num_records = 500
        user_ids = list(range(1, 101))
        
        # Create data list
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
        
        # Create DataFrame from the data
        df = spark.createDataFrame(data)
        logger.info(f"✅ Created DataFrame with {df.count()} records")
        
        # Transform: Apply deletion policy (filter out user_id < 10)
        df_filtered = df.filter(col("user_id") >= etl_config.INACTIVE_USER_THRESHOLD)
        logger.info(f"✅ After deletion policy: {df_filtered.count()} records")
        
        # Transform: Only keep completed transactions
        if etl_config.ONLY_COMPLETED_TRANSACTIONS:
            df_filtered = df_filtered.filter(col("status") == "COMPLETED")
            logger.info(f"✅ After status filter: {df_filtered.count()} records")
        
        # Transform: Add processing columns
        df_final = df_filtered \
            .withColumn("processing_date", current_timestamp()) \
            .withColumn("year", spark_year(current_timestamp()).cast(IntegerType())) \
            .withColumn("month", spark_month(current_timestamp()).cast(IntegerType())) \
            .withColumn("day", spark_day(current_timestamp()).cast(IntegerType()))
        
        # Show data quality summary
        quality_summary = DataFrameUtils.data_quality_summary(df_final)
        logger.info(f"✅ Data Quality Summary: {quality_summary}")
        
        # Validate deletion policy before loading
        min_user_id = df_final.agg({"user_id": "min"}).collect()[0][0]
        max_user_id = df_final.agg({"user_id": "max"}).collect()[0][0]
        count = df_final.count()
        
        logger.info(f"✅ Pre-load validation: Count={count}, Min ID={min_user_id}, Max ID={max_user_id}")
        
        assert min_user_id >= etl_config.INACTIVE_USER_THRESHOLD, \
            f"Deletion policy failed: found user_id {min_user_id} < {etl_config.INACTIVE_USER_THRESHOLD}"
        
        # Select columns in the correct order for PostgreSQL table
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
        
        # Show sample data in dry run mode
        if is_dry_run:
            logger.info("=" * 80)
            logger.info("🔍 DRY RUN: Sample of data that would be loaded:")
            logger.info("=" * 80)
            df_to_load.show(20, truncate=False)
            
            # Show statistics
            logger.info("\n📊 DRY RUN: Data Statistics:")
            logger.info(f"Total records to load: {df_to_load.count()}")
            df_to_load.describe(["user_id", "amount"]).show()
            
            # Show user_id distribution
            logger.info("\n📊 DRY RUN: User ID Distribution (top 10):")
            df_to_load.groupBy("user_id").count().orderBy(col("count").desc()).show(10)
            
            logger.info("\n" + "=" * 80)
            logger.info("🔍 DRY RUN: All validations passed! Ready for production run.")
            logger.info("=" * 80)
        else:
            # Load data to PostgreSQL using JDBC
            # Update JDBC URL and properties to match docker-compose settings
            jdbc_url = f"jdbc:postgresql://{db_config.POSTGRES_HOST}:{db_config.POSTGRES_PORT}/airflow"
            jdbc_properties = {
                "user": "airflow",
                "password": "airflow",
                "driver": "org.postgresql.Driver"
            }
            
            logger.info("📤 Loading data to PostgreSQL...")
            DataFrameUtils.write_to_postgres(
                spark=spark,
                df=df_to_load,
                jdbc_url=jdbc_url,
                table="transactions",
                properties=jdbc_properties,
                mode="append"
            )
            
            # Read back and validate
            logger.info("✅ Validating loaded data...")
            df_loaded = DataFrameUtils.read_from_postgres(
                spark=spark,
                jdbc_url=jdbc_url,
                table="transactions",
                properties=jdbc_properties
            )
            
            # Final validation
            loaded_count = df_loaded.count()
            loaded_min_id = df_loaded.agg({"user_id": "min"}).collect()[0][0]
            loaded_max_id = df_loaded.agg({"user_id": "max"}).collect()[0][0]
            
            logger.info(f"✅ Post-load validation: Count={loaded_count}, Min ID={loaded_min_id}, Max ID={loaded_max_id}")
            
            assert loaded_min_id >= etl_config.INACTIVE_USER_THRESHOLD, \
                f"Validation failed: found user_id {loaded_min_id} < {etl_config.INACTIVE_USER_THRESHOLD} in database"
        
        logger.info("✅ ETL Pipeline Completed Successfully!")
        
    except Exception as e:
        logger.error(f"❌ Error: {str(e)}", exc_info=True)
        raise
    finally:
        # Clean up Spark session
        if spark:
            SparkSessionManager.stop_session()
            logger.info("✅ Spark session stopped")

task_etl = PythonOperator(
    task_id='extract_transform_load',
    python_callable=extract_transform_load_data,
    dag=dag,
)