# dags/utils/database_connectors.py

import logging
from typing import List, Dict, Any, Optional
from datetime import datetime

logger = logging.getLogger(__name__)


class PostgreSQLConnector:
    """PostgreSQL connection helper"""
    
    def __init__(self, host: str, port: int, user: str, password: str, database: str):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.conn = None
    
    def connect(self) -> None:
        """Establish database connection"""
        try:
            import psycopg2
            self.conn = psycopg2.connect(
                host=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
                database=self.database
            )
            logger.info(f"Connected to PostgreSQL at {self.host}:{self.port}")
        except Exception as e:
            logger.error(f"Failed to connect: {str(e)}")
            raise
    
    def disconnect(self) -> None:
        """Close database connection"""
        if self.conn:
            self.conn.close()
            logger.info("Disconnected from PostgreSQL")
    
    def execute_query(self, query: str, params: tuple = None) -> List[Dict]:
        """Execute SELECT query"""
        if not self.conn:
            self.connect()
        
        cursor = self.conn.cursor()
        try:
            cursor.execute(query, params or ())
            if cursor.description:
                columns = [desc[0] for desc in cursor.description]
                results = [dict(zip(columns, row)) for row in cursor.fetchall()]
                logger.info(f"Query returned {len(results)} rows")
                return results
            return []
        except Exception as e:
            logger.error(f"Query failed: {str(e)}")
            raise
        finally:
            cursor.close()
    
    def execute_update(self, query: str, params: tuple = None) -> int:
        """Execute INSERT/UPDATE/DELETE query and return affected rows"""
        if not self.conn:
            self.connect()
        
        cursor = self.conn.cursor()
        try:
            cursor.execute(query, params or ())
            affected_rows = cursor.rowcount
            self.conn.commit()
            logger.info(f"Query affected {affected_rows} rows")
            return affected_rows
        except Exception as e:
            self.conn.rollback()
            logger.error(f"Update failed: {str(e)}")
            raise
        finally:
            cursor.close()
    
    def delete_by_time_range(self, table: str, time_column: str, start_time: datetime, end_time: datetime) -> int:
        """Delete records within time range"""
        query = f"DELETE FROM {table} WHERE {time_column} >= %s AND {time_column} <= %s"
        return self.execute_update(query, (start_time, end_time))
    
    def delete_by_id(self, table: str, id_column: str, ids: List[int]) -> int:
        """Delete records by IDs"""
        placeholders = ','.join(['%s'] * len(ids))
        query = f"DELETE FROM {table} WHERE {id_column} IN ({placeholders})"
        return self.execute_update(query, tuple(ids))


class MySQLConnector:
    """MySQL connection helper"""
    
    def __init__(self, host: str, port: int, user: str, password: str, database: str):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.conn = None
    
    def connect(self) -> None:
        """Establish database connection"""
        try:
            import pymysql
            self.conn = pymysql.connect(
                host=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
                database=self.database,
                cursorclass=pymysql.cursors.DictCursor
            )
            logger.info(f"Connected to MySQL at {self.host}:{self.port}")
        except Exception as e:
            logger.error(f"Failed to connect: {str(e)}")
            raise
    
    def disconnect(self) -> None:
        """Close database connection"""
        if self.conn:
            self.conn.close()
            logger.info("Disconnected from MySQL")
    
    def execute_query(self, query: str, params: tuple = None) -> List[Dict]:
        """Execute SELECT query"""
        if not self.conn:
            self.connect()
        
        cursor = self.conn.cursor()
        try:
            cursor.execute(query, params or ())
            results = cursor.fetchall()
            logger.info(f"Query returned {len(results)} rows")
            return results
        except Exception as e:
            logger.error(f"Query failed: {str(e)}")
            raise
        finally:
            cursor.close()
    
    def execute_update(self, query: str, params: tuple = None) -> int:
        """Execute INSERT/UPDATE/DELETE query and return affected rows"""
        if not self.conn:
            self.connect()
        
        cursor = self.conn.cursor()
        try:
            affected_rows = cursor.execute(query, params or ())
            self.conn.commit()
            logger.info(f"Query affected {affected_rows} rows")
            return affected_rows
        except Exception as e:
            self.conn.rollback()
            logger.error(f"Update failed: {str(e)}")
            raise
        finally:
            cursor.close()
    
    def delete_by_time_range(self, table: str, time_column: str, start_time: datetime, end_time: datetime) -> int:
        """Delete records within time range"""
        query = f"DELETE FROM {table} WHERE {time_column} >= %s AND {time_column} <= %s"
        return self.execute_update(query, (start_time, end_time))
    
    def delete_by_id(self, table: str, id_column: str, ids: List[int]) -> int:
        """Delete records by IDs"""
        placeholders = ','.join(['%s'] * len(ids))
        query = f"DELETE FROM {table} WHERE {id_column} IN ({placeholders})"
        return self.execute_update(query, tuple(ids))


class ElasticsearchConnector:
    """Elasticsearch connection helper"""
    
    def __init__(self, host: str, port: int, user: str = "", password: str = "", use_ssl: bool = False):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.use_ssl = use_ssl
        self.client = None
    
    def connect(self) -> None:
        """Establish Elasticsearch connection"""
        try:
            from elasticsearch import Elasticsearch
            
            if self.user and self.password:
                self.client = Elasticsearch(
                    [f"{'https' if self.use_ssl else 'http'}://{self.host}:{self.port}"],
                    basic_auth=(self.user, self.password),
                    verify_certs=False
                )
            else:
                self.client = Elasticsearch([f"http://{self.host}:{self.port}"])
            
            if self.client.ping():
                logger.info(f"Connected to Elasticsearch at {self.host}:{self.port}")
            else:
                raise Exception("Failed to ping Elasticsearch")
        except Exception as e:
            logger.error(f"Failed to connect: {str(e)}")
            raise
    
    def index_document(self, index: str, document: Dict, doc_id: Optional[str] = None) -> Dict:
        """Index a document"""
        if not self.client:
            self.connect()
        
        try:
            result = self.client.index(index=index, document=document, id=doc_id)
            logger.info(f"Indexed document to {index}")
            return result
        except Exception as e:
            logger.error(f"Failed to index document: {str(e)}")
            raise
    
    def bulk_index(self, index: str, documents: List[Dict]) -> Dict:
        """Bulk index documents"""
        if not self.client:
            self.connect()
        
        try:
            from elasticsearch.helpers import bulk
            
            actions = [
                {"_index": index, "_source": doc}
                for doc in documents
            ]
            success, failed = bulk(self.client, actions)
            logger.info(f"Bulk indexed {success} documents to {index}, {len(failed)} failed")
            return {"success": success, "failed": failed}
        except Exception as e:
            logger.error(f"Failed to bulk index: {str(e)}")
            raise
    
    def delete_by_time_range(self, index: str, time_field: str, start_time: datetime, end_time: datetime) -> Dict:
        """Delete documents within time range using delete_by_query"""
        if not self.client:
            self.connect()
        
        try:
            query = {
                "query": {
                    "range": {
                        time_field: {
                            "gte": start_time.isoformat(),
                            "lte": end_time.isoformat()
                        }
                    }
                }
            }
            result = self.client.delete_by_query(index=index, body=query)
            deleted = result.get("deleted", 0)
            logger.info(f"Deleted {deleted} documents from {index}")
            return result
        except Exception as e:
            logger.error(f"Failed to delete by time range: {str(e)}")
            raise
    
    def delete_by_id(self, index: str, ids: List[str]) -> Dict:
        """Delete documents by IDs"""
        if not self.client:
            self.connect()
        
        try:
            from elasticsearch.helpers import bulk
            
            actions = [
                {"_op_type": "delete", "_index": index, "_id": doc_id}
                for doc_id in ids
            ]
            success, failed = bulk(self.client, actions)
            logger.info(f"Deleted {success} documents from {index}, {len(failed)} failed")
            return {"success": success, "failed": failed}
        except Exception as e:
            logger.error(f"Failed to delete by IDs: {str(e)}")
            raise