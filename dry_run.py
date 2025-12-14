#!/usr/bin/env python3
"""
Dry Run Script for ETL Pipeline
Run this script to test the ETL pipeline without writing to the database

Usage:
    # Option 1: Run inside Airflow container
    docker-compose exec airflow-webserver python /opt/airflow/dry_run.py
    
    # Option 2: Run as a Python task in Airflow UI with conf: {"dry_run": true}
"""

import sys
import os
import logging

# Add dags directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'dags'))

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

try:
    from pyspark.sql.functions import col
    from config import DatabaseConfig, ETLConfig
    from utils.spark_utils import SparkSessionManager, DataFrameUtils
except ImportError as e:
    logger.error(f"❌ Missing dependencies: {e}")
    logger.error("Please run this script inside the Airflow Docker container:")
    logger.error("  docker-compose exec airflow-webserver python /opt/airflow/dry_run.py")
    sys.exit(1)

def main():
    """Run ETL pipeline in dry run mode"""
    spark = None
    try:
        # Initialize configurations
        db_config = DatabaseConfig()
        etl_config = ETLConfig()
        
        logger.info("=" * 80)
        logger.info("🔍 STARTING DRY RUN - ETL Pipeline Test")
        logger.info("=" * 80)
        logger.info(f"Deletion Policy: {etl_config.get_deletion_policy_description()}")
        logger.info(f"Only Completed Transactions: {etl_config.ONLY_COMPLETED_TRANSACTIONS}")
        logger.info("=" * 80)
        
        # Initialize Spark session
        spark = SparkSessionManager.get_session(
            app_name=db_config.SPARK_APP_NAME + "_DRY_RUN",
            master=db_config.SPARK_MASTER
        )
        logger.info("✅ Spark session initialized")
        
        # Import the ETL function
        from multi_db_etl_pipeline import extract_transform_load_data
        
        # Run in dry run mode
        extract_transform_load_data(dry_run=True)
        
        logger.info("=" * 80)
        logger.info("✅ DRY RUN COMPLETED SUCCESSFULLY!")
        logger.info("=" * 80)
        
    except Exception as e:
        logger.error(f"❌ Error during dry run: {str(e)}", exc_info=True)
        sys.exit(1)
    finally:
        # Clean up Spark session
        if spark:
            SparkSessionManager.stop_session()
            logger.info("✅ Spark session stopped")

if __name__ == "__main__":
    main()

