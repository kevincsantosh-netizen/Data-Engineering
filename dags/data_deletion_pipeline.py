from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import logging
from typing import List, Optional

from config import DatabaseConfig
from utils.database_connectors import PostgreSQLConnector, MySQLConnector, ElasticsearchConnector

logger = logging.getLogger(__name__)

# Initialize configurations
db_config = DatabaseConfig()

default_args = {
    'owner': 'data-engineer',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2025, 1, 1),
}

dag = DAG(
    'data_deletion_pipeline',
    default_args=default_args,
    description='Pipeline to delete data from PostgreSQL, MySQL, and Elasticsearch based on time range or IDs',
    schedule_interval=None,  # Manual trigger only
    catchup=False,
)

def delete_data_from_databases(**context):
    """Delete data from all databases based on time range or IDs"""
    try:
        # Get parameters from DAG run configuration
        dag_run_conf = context.get('dag_run', {}).conf or {} if context else {}
        
        # Parameters
        deletion_type = dag_run_conf.get('deletion_type', 'time_range')  # 'time_range' or 'id'
        start_time = dag_run_conf.get('start_time')
        end_time = dag_run_conf.get('end_time')
        ids = dag_run_conf.get('ids', [])  # List of IDs
        
        # Table/index configuration
        table_name = dag_run_conf.get('table_name', 'transactions')
        time_column = dag_run_conf.get('time_column', 'processing_date')  # Column for time-based deletion
        id_column = dag_run_conf.get('id_column', 'id')  # Column for ID-based deletion
        
        logger.info("=" * 80)
        logger.info("🗑️  Starting Data Deletion Pipeline")
        logger.info("=" * 80)
        logger.info(f"Deletion Type: {deletion_type}")
        logger.info(f"Table/Index: {table_name}")
        
        deletion_summary = {
            'postgresql': {'deleted': 0, 'status': 'pending'},
            'mysql': {'deleted': 0, 'status': 'pending'},
            'elasticsearch': {'deleted': 0, 'status': 'pending'}
        }
        
        # 1. Delete from PostgreSQL
        logger.info("\n" + "=" * 80)
        logger.info("🗑️  Deleting from PostgreSQL...")
        logger.info("=" * 80)
        try:
            pg_conn = PostgreSQLConnector(
                host=db_config.POSTGRES_HOST,
                port=db_config.POSTGRES_PORT,
                user="airflow",
                password="airflow",
                database="airflow"
            )
            pg_conn.connect()
            
            if deletion_type == 'time_range':
                if not start_time or not end_time:
                    raise ValueError("start_time and end_time are required for time_range deletion")
                
                start_dt = datetime.fromisoformat(start_time) if isinstance(start_time, str) else start_time
                end_dt = datetime.fromisoformat(end_time) if isinstance(end_time, str) else end_time
                
                logger.info(f"Time Range: {start_dt} to {end_dt}")
                deleted = pg_conn.delete_by_time_range(table_name, time_column, start_dt, end_dt)
                deletion_summary['postgresql']['deleted'] = deleted
                deletion_summary['postgresql']['status'] = 'success'
                logger.info(f"✅ PostgreSQL: Deleted {deleted} records")
                
            elif deletion_type == 'id':
                if not ids or len(ids) == 0:
                    raise ValueError("ids list is required for ID-based deletion")
                
                id_list = [int(id_val) for id_val in ids]
                logger.info(f"IDs to delete: {id_list}")
                deleted = pg_conn.delete_by_id(table_name, id_column, id_list)
                deletion_summary['postgresql']['deleted'] = deleted
                deletion_summary['postgresql']['status'] = 'success'
                logger.info(f"✅ PostgreSQL: Deleted {deleted} records")
            
            pg_conn.disconnect()
            
        except Exception as e:
            deletion_summary['postgresql']['status'] = 'failed'
            logger.error(f"❌ PostgreSQL deletion failed: {str(e)}")
        
        # 2. Delete from MySQL
        logger.info("\n" + "=" * 80)
        logger.info("🗑️  Deleting from MySQL...")
        logger.info("=" * 80)
        try:
            mysql_conn = MySQLConnector(
                host=db_config.MYSQL_HOST,
                port=db_config.MYSQL_PORT,
                user=db_config.MYSQL_USER,
                password=db_config.MYSQL_PASSWORD,
                database=db_config.MYSQL_DB
            )
            mysql_conn.connect()
            
            if deletion_type == 'time_range':
                if not start_time or not end_time:
                    raise ValueError("start_time and end_time are required for time_range deletion")
                
                start_dt = datetime.fromisoformat(start_time) if isinstance(start_time, str) else start_time
                end_dt = datetime.fromisoformat(end_time) if isinstance(end_time, str) else end_time
                
                logger.info(f"Time Range: {start_dt} to {end_dt}")
                deleted = mysql_conn.delete_by_time_range(table_name, time_column, start_dt, end_dt)
                deletion_summary['mysql']['deleted'] = deleted
                deletion_summary['mysql']['status'] = 'success'
                logger.info(f"✅ MySQL: Deleted {deleted} records")
                
            elif deletion_type == 'id':
                if not ids or len(ids) == 0:
                    raise ValueError("ids list is required for ID-based deletion")
                
                id_list = [int(id_val) for id_val in ids]
                logger.info(f"IDs to delete: {id_list}")
                deleted = mysql_conn.delete_by_id(table_name, id_column, id_list)
                deletion_summary['mysql']['deleted'] = deleted
                deletion_summary['mysql']['status'] = 'success'
                logger.info(f"✅ MySQL: Deleted {deleted} records")
            
            mysql_conn.disconnect()
            
        except Exception as e:
            deletion_summary['mysql']['status'] = 'failed'
            logger.error(f"❌ MySQL deletion failed: {str(e)}")
        
        # 3. Delete from Elasticsearch
        logger.info("\n" + "=" * 80)
        logger.info("🗑️  Deleting from Elasticsearch...")
        logger.info("=" * 80)
        try:
            es_conn = ElasticsearchConnector(
                host=db_config.ELASTICSEARCH_HOST,
                port=db_config.ELASTICSEARCH_PORT,
                user=db_config.ELASTICSEARCH_USER,
                password=db_config.ELASTICSEARCH_PASSWORD
            )
            es_conn.connect()
            
            index_name = db_config.ELASTICSEARCH_INDEX
            
            if deletion_type == 'time_range':
                if not start_time or not end_time:
                    raise ValueError("start_time and end_time are required for time_range deletion")
                
                start_dt = datetime.fromisoformat(start_time) if isinstance(start_time, str) else start_time
                end_dt = datetime.fromisoformat(end_time) if isinstance(end_time, str) else end_time
                
                logger.info(f"Time Range: {start_dt} to {end_dt}")
                result = es_conn.delete_by_time_range(index_name, time_column, start_dt, end_dt)
                deleted = result.get('deleted', 0)
                deletion_summary['elasticsearch']['deleted'] = deleted
                deletion_summary['elasticsearch']['status'] = 'success'
                logger.info(f"✅ Elasticsearch: Deleted {deleted} documents")
                
            elif deletion_type == 'id':
                if not ids or len(ids) == 0:
                    raise ValueError("ids list is required for ID-based deletion")
                
                id_list = [str(id_val) for id_val in ids]  # Elasticsearch IDs are strings
                logger.info(f"IDs to delete: {id_list}")
                result = es_conn.delete_by_id(index_name, id_list)
                deleted = result.get('success', 0)
                deletion_summary['elasticsearch']['deleted'] = deleted
                deletion_summary['elasticsearch']['status'] = 'success'
                logger.info(f"✅ Elasticsearch: Deleted {deleted} documents")
            
        except Exception as e:
            deletion_summary['elasticsearch']['status'] = 'failed'
            logger.error(f"❌ Elasticsearch deletion failed: {str(e)}")
        
        # Summary
        logger.info("\n" + "=" * 80)
        logger.info("📊 Deletion Summary")
        logger.info("=" * 80)
        for db, summary in deletion_summary.items():
            status_emoji = "✅" if summary['status'] == 'success' else "❌"
            logger.info(f"{status_emoji} {db.upper()}: {summary['status']} - {summary['deleted']} records deleted")
        
        logger.info("\n" + "=" * 80)
        logger.info("✅ Data Deletion Pipeline Completed!")
        logger.info("=" * 80)
        
        return deletion_summary
        
    except Exception as e:
        logger.error(f"❌ Error: {str(e)}", exc_info=True)
        raise

task_delete = PythonOperator(
    task_id='delete_data_from_all_databases',
    python_callable=delete_data_from_databases,
    dag=dag,
)

