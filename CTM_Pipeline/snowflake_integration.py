"""
Snowflake Integration Module - MERGE-Based Implementation

This module handles the integration with Snowflake for loading
CallTrackingMetrics data using MERGE operations for proper duplicate handling.

Author: Platform Engineer
Date: June 2025
Version: 2.0 - MERGE Implementation
"""

import logging
import os
import re
from datetime import datetime
import pandas as pd
from typing import Optional, Dict, Any, List
import json
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from cryptography.hazmat.backends import default_backend
import base64

class SnowflakeIntegration:
    """
    Class for Snowflake integration using MERGE operations for safe data loading.
    """
    
    def __init__(self, secrets_scope: str = "keyvault-scope", dbutils=None):
        """
        Initialize Snowflake integration.
        
        Args:
            secrets_scope: Databricks secrets scope name
            dbutils: Databricks utilities object (passed from notebook)
        """
        self.logger = logging.getLogger(__name__)
        self.secrets_scope = secrets_scope
        
        # Store dbutils if provided
        self.dbutils = dbutils
        
        # Initialize Snowflake connection parameters
        self.account = self._get_secret("SnowflakeConfigAccount", "j8975t1.east-us-2.azure")
        self.user = self._get_secret("snowflakeServiceUserLogin", "SERVICEUSER")
        self.private_key_raw = self._get_secret("SnowflakeServiceUserPrivateKey", "")
        self.warehouse = self._get_secret("SnowflakeConfigWarehouse", "FIVETRAN_WH")
        self.database = self._get_secret("SnowflakeConfigDB", "LANDING_DEV")
        self.schema = self._get_secret("SnowflakeCallTrackingSchema", "CALL_TRACKING")
        self.role = self._get_secret("SnowflakeConfigRole", "SNOWFLAKELOADER")
        self.table_name = self._get_secret("SnowflakeCTMTableName", "CALL_TRACKINGMETRICSTEST")
        self.log_table_name = self._get_secret("SnowflakeCTMLogTableName", "CALL_TRACKINGINGESTIONLOGTEST")
        self.stage_name = self._get_secret("SnowflakeCallTrackingStage", "CALL_TRACKING_STAGE")
        
        # Process private key
        self.private_key = self._process_private_key()
        
        # Connection object
        self.connection = None
        
        # Track if table has been created in this session
        self.table_created = False
        
        self.logger.info(f"Initialized Snowflake integration for {self.account} with MERGE-based loading")
    
    def _get_secret(self, key: str, default_value: str = "") -> str:
        """
        Get secret from Databricks secrets with fallback.
        
        Args:
            key: Secret key name
            default_value: Default value if secret retrieval fails
            
        Returns:
            Secret value or default
        """
        try:
            # Try to get dbutils from global scope if not provided
            if self.dbutils is None:
                try:
                    # Import dbutils from the global namespace in Databricks
                    import builtins
                    if hasattr(builtins, 'dbutils'):
                        self.dbutils = builtins.dbutils
                    else:
                        # Try to get from globals
                        import sys
                        if 'dbutils' in globals():
                            self.dbutils = globals()['dbutils']
                        else:
                            # Last resort - try to import from pyspark
                            from pyspark.dbutils import DBUtils
                            from pyspark.sql import SparkSession
                            
                            spark = SparkSession.builder.getOrCreate()
                            self.dbutils = DBUtils(spark)
                except Exception as e:
                    self.logger.warning(f"Error initializing dbutils: {str(e)}")
                    # Return default value if dbutils is not available
                    return default_value
            
            # Get secret from Databricks secrets
            secret_value = self.dbutils.secrets.get(scope=self.secrets_scope, key=key)
            return secret_value
        except Exception as e:
            self.logger.warning(f"Error retrieving secret {key} from scope {self.secrets_scope}: {str(e)}")
            # Return default value if secret retrieval fails
            return default_value
    
    def _process_private_key(self):
        """
        Process the private key for Snowflake authentication.
        
        Returns:
            Processed private key object
        """
        try:
            if not self.private_key_raw:
                self.logger.error("No private key found in secrets")
                return None
            
            # The private key might be base64 encoded or PEM format
            private_key_str = self.private_key_raw
            
            # If it looks like base64, decode it first
            if not private_key_str.startswith('-----BEGIN'):
                try:
                    private_key_str = base64.b64decode(private_key_str).decode('utf-8')
                except Exception as e:
                    self.logger.warning(f"Failed to decode base64 private key: {str(e)}")
            
            # Load the private key
            private_key = load_pem_private_key(
                private_key_str.encode('utf-8'),
                password=None,  # Assuming no passphrase
                backend=default_backend()
            )
            
            # Convert to DER format for Snowflake
            private_key_der = private_key.private_bytes(
                encoding=serialization.Encoding.DER,
                format=serialization.PrivateFormat.PKCS8,
                encryption_algorithm=serialization.NoEncryption()
            )
            
            self.logger.info("Successfully processed private key for Snowflake authentication")
            return private_key_der
            
        except Exception as e:
            self.logger.error(f"Error processing private key: {str(e)}")
            return None
    
    def _sanitize_column_name(self, column_name: str) -> str:
        """
        Sanitize column names for Snowflake compatibility.
        
        Args:
            column_name: Original column name
            
        Returns:
            Sanitized column name
        """
        # Replace problematic characters
        sanitized = column_name
        
        # Replace @ symbol with _AT_
        sanitized = sanitized.replace('@', '_AT_')
        
        # Replace other problematic characters
        sanitized = re.sub(r'[^a-zA-Z0-9_]', '_', sanitized)
        
        # Ensure it doesn't start with a number
        if sanitized and sanitized[0].isdigit():
            sanitized = f"COL_{sanitized}"
        
        # Ensure it's not empty
        if not sanitized:
            sanitized = "UNKNOWN_COLUMN"
        
        # Convert to uppercase (Snowflake convention)
        sanitized = sanitized.upper()
        
        return sanitized
    
    def _prepare_dataframe_for_snowflake(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Prepare DataFrame for Snowflake insertion by sanitizing column names.
        
        Args:
            df: Original DataFrame
            
        Returns:
            DataFrame with sanitized column names
        """
        # Create a copy to avoid modifying the original
        df_copy = df.copy()
        
        # Create mapping of original to sanitized column names
        column_mapping = {}
        for col in df_copy.columns:
            sanitized_col = self._sanitize_column_name(col)
            column_mapping[col] = sanitized_col
        
        # Rename columns
        df_copy = df_copy.rename(columns=column_mapping)
        
        # Log the column mapping for debugging
        if column_mapping:
            self.logger.info(f"Column name mapping applied: {len(column_mapping)} columns renamed")
            for original, sanitized in column_mapping.items():
                if original != sanitized:
                    self.logger.debug(f"Renamed column: '{original}' -> '{sanitized}'")
        
        return df_copy
    
    def _get_connection(self):
        """
        Get Snowflake connection using private key authentication.
        
        Returns:
            Snowflake connection object
        """
        if self.connection is None:
            try:
                import snowflake.connector
                
                self.logger.info(f"Connecting to Snowflake account: {self.account} with private key authentication")
                
                if self.private_key is None:
                    raise Exception("Private key is not available for authentication")
                
                self.connection = snowflake.connector.connect(
                    account=self.account,
                    user=self.user,
                    private_key=self.private_key,
                    warehouse=self.warehouse,
                    database=self.database,
                    schema=self.schema,
                    role=self.role
                )
                
                self.logger.info("Successfully connected to Snowflake using private key authentication")
            except Exception as e:
                self.logger.error(f"Error connecting to Snowflake: {str(e)}")
                raise
        
        return self.connection
    
    def execute_query(self, query: str) -> pd.DataFrame:
        """
        Execute a query and return results as DataFrame.
        
        Args:
            query: SQL query to execute
            
        Returns:
            Query results as DataFrame
        """
        try:
            self.logger.info(f"Executing query: {query[:100]}...")
            
            connection = self._get_connection()
            cursor = connection.cursor()
            
            cursor.execute(query)
            
            # Fetch results
            results = cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
            
            # Convert to DataFrame
            df = pd.DataFrame(results, columns=columns)
            
            cursor.close()
            
            self.logger.info(f"Query executed successfully, returned {len(df)} rows")
            return df
        except Exception as e:
            self.logger.error(f"Error executing query: {str(e)}")
            raise
    
    def _create_table_if_not_exists(self, df: pd.DataFrame):
        """
        Create table if it doesn't exist (never drop existing table).
        
        Args:
            df: DataFrame with sanitized column names
        """
        try:
            if self.table_created:
                return  # Table already created in this session
            
            self.logger.info(f"Checking if table {self.schema}.{self.table_name} exists")
            
            # Check if table exists
            check_query = f"""
            SELECT COUNT(*) as table_exists 
            FROM INFORMATION_SCHEMA.TABLES 
            WHERE TABLE_SCHEMA = '{self.schema}' 
            AND TABLE_NAME = '{self.table_name}'
            """
            
            result = self.execute_query(check_query)
            table_exists = result['TABLE_EXISTS'].iloc[0] > 0
            
            if not table_exists:
                self.logger.info(f"Creating table {self.schema}.{self.table_name}")
                
                # Build column definitions
                column_definitions = []
                for col in df.columns:
                    # Use VARCHAR for all columns to handle any data type
                    column_definitions.append(f'"{col}" VARCHAR(16777216)')
                
                # Add metadata columns
                column_definitions.append("INGESTION_TIMESTAMP TIMESTAMP DEFAULT CURRENT_TIMESTAMP")
                column_definitions.append("LAST_UPDATED TIMESTAMP DEFAULT CURRENT_TIMESTAMP")
                
                # Create table query
                create_table_query = f"""
                CREATE TABLE {self.schema}.{self.table_name} (
                    {', '.join(column_definitions)}
                )
                """
                
                self.execute_query(create_table_query)
                self.logger.info(f"Table {self.schema}.{self.table_name} created successfully with {len(df.columns)} columns")
            else:
                self.logger.info(f"Table {self.schema}.{self.table_name} already exists")
            
            self.table_created = True
            
        except Exception as e:
            self.logger.error(f"Error creating table: {str(e)}")
            raise
    
    def _create_temp_table(self, df: pd.DataFrame, temp_table_name: str):
        """
        Create a temporary table for staging data.
        
        Args:
            df: DataFrame with data to stage
            temp_table_name: Name of temporary table
        """
        try:
            self.logger.info(f"Creating temporary table {temp_table_name}")
            
            # Drop temp table if it exists
            drop_temp_query = f"DROP TABLE IF EXISTS {temp_table_name}"
            self.execute_query(drop_temp_query)
            
            # Build column definitions (same as main table)
            column_definitions = []
            for col in df.columns:
                column_definitions.append(f'"{col}" VARCHAR(16777216)')
            
            # Create temporary table
            create_temp_query = f"""
            CREATE TEMPORARY TABLE {temp_table_name} (
                {', '.join(column_definitions)}
            )
            """
            
            self.execute_query(create_temp_query)
            self.logger.info(f"Temporary table {temp_table_name} created successfully")
            
        except Exception as e:
            self.logger.error(f"Error creating temporary table: {str(e)}")
            raise
    
    def _insert_into_temp_table(self, df: pd.DataFrame, temp_table_name: str):
        """
        Insert data into temporary table.
        
        Args:
            df: DataFrame to insert
            temp_table_name: Name of temporary table
        """
        try:
            self.logger.info(f"Inserting {len(df)} rows into temporary table {temp_table_name}")
            
            # Get connection
            connection = self._get_connection()
            cursor = connection.cursor()
            
            # Convert DataFrame to records for insertion
            records = df.to_dict('records')
            
            # Prepare insert query
            columns = list(df.columns)
            placeholders = ', '.join(['%s'] * len(columns))
            quoted_columns = [f'"{col}"' for col in columns]
            
            insert_query = f"""
            INSERT INTO {temp_table_name} ({', '.join(quoted_columns)})
            VALUES ({placeholders})
            """
            
            # Convert records to list of tuples
            values = []
            for record in records:
                row = []
                for col in columns:
                    value = record[col]
                    # Handle None values
                    if pd.isna(value) or value is None:
                        row.append(None)
                    else:
                        row.append(str(value))
                values.append(tuple(row))
            
            # Execute batch insert
            cursor.executemany(insert_query, values)
            connection.commit()
            cursor.close()
            
            self.logger.info(f"Successfully inserted {len(df)} rows into temporary table")
            
        except Exception as e:
            self.logger.error(f"Error inserting into temporary table: {str(e)}")
            raise
    
    def _get_primary_key_column(self, df: pd.DataFrame) -> str:
        """
        Determine the primary key column for MERGE operations.
        
        Args:
            df: DataFrame to analyze
            
        Returns:
            Primary key column name
        """
        # Look for common ID columns (case insensitive)
        potential_keys = ['CALL_ID', 'ID', 'CALLID', 'CALL_TRACKING_ID']
        
        for col in df.columns:
            if col.upper() in potential_keys:
                return col
        
        # If no obvious key found, use the first column
        if len(df.columns) > 0:
            self.logger.warning(f"No obvious primary key found, using first column: {df.columns[0]}")
            return df.columns[0]
        
        raise Exception("No columns found in DataFrame for primary key")
    
    def _execute_merge_operation(self, df: pd.DataFrame, temp_table_name: str):
        """
        Execute MERGE operation to upsert data.
        
        Args:
            df: DataFrame being merged
            temp_table_name: Name of temporary table with new data
        """
        try:
            self.logger.info(f"Executing MERGE operation from {temp_table_name} to {self.schema}.{self.table_name}")
            
            # Get primary key column
            primary_key = self._get_primary_key_column(df)
            self.logger.info(f"Using primary key column: {primary_key}")
            
            # Build column list for UPDATE and INSERT
            columns = [col for col in df.columns if col != primary_key]
            
            # Build UPDATE SET clause
            update_clauses = []
            for col in columns:
                update_clauses.append(f'target."{col}" = source."{col}"')
            update_clauses.append('target."LAST_UPDATED" = CURRENT_TIMESTAMP')
            
            # Build INSERT columns and values
            insert_columns = [f'"{col}"' for col in df.columns]
            insert_columns.extend(['"INGESTION_TIMESTAMP"', '"LAST_UPDATED"'])
            
            insert_values = [f'source."{col}"' for col in df.columns]
            insert_values.extend(['CURRENT_TIMESTAMP', 'CURRENT_TIMESTAMP'])
            
            # Build MERGE query
            merge_query = f"""
            MERGE INTO {self.schema}.{self.table_name} AS target
            USING {temp_table_name} AS source
            ON target."{primary_key}" = source."{primary_key}"
            WHEN MATCHED THEN 
                UPDATE SET {', '.join(update_clauses)}
            WHEN NOT MATCHED THEN
                INSERT ({', '.join(insert_columns)})
                VALUES ({', '.join(insert_values)})
            """
            
            # Execute MERGE
            connection = self._get_connection()
            cursor = connection.cursor()
            cursor.execute(merge_query)
            
            # Get merge statistics
            rows_inserted = cursor.rowcount if hasattr(cursor, 'rowcount') else 0
            connection.commit()
            cursor.close()
            
            self.logger.info(f"MERGE completed successfully, affected {rows_inserted} rows")
            
        except Exception as e:
            self.logger.error(f"Error executing MERGE operation: {str(e)}")
            raise
    
    def ensure_log_table_exists(self):
        """
        Ensure the ingestion log table exists.
        """
        try:
            self.logger.info(f"Checking if log table {self.schema}.{self.log_table_name} exists")
            
            # Check if log table exists
            check_query = f"""
            SELECT COUNT(*) as table_exists 
            FROM INFORMATION_SCHEMA.TABLES 
            WHERE TABLE_SCHEMA = '{self.schema}' 
            AND TABLE_NAME = '{self.log_table_name}'
            """
            
            result = self.execute_query(check_query)
            table_exists = result['TABLE_EXISTS'].iloc[0] > 0
            
            if not table_exists:
                # Create log table
                create_log_table_query = f"""
                CREATE TABLE {self.schema}.{self.log_table_name} (
                    INGESTION_TIMESTAMP TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    DATA_START_DATE DATE NOT NULL,
                    DATA_END_DATE DATE NOT NULL,
                    FILENAME STRING NOT NULL,
                    IS_HISTORIC BOOLEAN DEFAULT FALSE,
                    RECORDS_PROCESSED INTEGER,
                    LOAD_TYPE STRING DEFAULT 'MERGE'
                )
                """
                
                self.execute_query(create_log_table_query)
                self.logger.info(f"Log table {self.schema}.{self.log_table_name} created successfully")
            else:
                self.logger.info(f"Log table {self.schema}.{self.log_table_name} already exists")
                
        except Exception as e:
            self.logger.error(f"Error creating log table: {str(e)}")
            raise
    
    def load_dataframe_to_snowflake(self, df: pd.DataFrame, date: datetime, filename: str, is_historic: bool = False) -> bool:
        """
        Load DataFrame to Snowflake using MERGE operations for safe upserts.
        
        Args:
            df: DataFrame to load
            date: Date for the data
            filename: Source filename
            is_historic: Whether this is a historic load
            
        Returns:
            True if successful, False otherwise
        """
        try:
            self.logger.info(f"Loading {len(df)} rows to Snowflake using MERGE operation")
            
            # Prepare DataFrame with sanitized column names
            df_sanitized = self._prepare_dataframe_for_snowflake(df)
            
            # Create main table if it doesn't exist (never drop)
            self._create_table_if_not_exists(df_sanitized)
            
            # Ensure log table exists
            self.ensure_log_table_exists()
            
            # Create temporary table for staging
            temp_table_name = f"TEMP_CTM_LOAD_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            self._create_temp_table(df_sanitized, temp_table_name)
            
            # Insert data into temporary table
            self._insert_into_temp_table(df_sanitized, temp_table_name)
            
            # Execute MERGE operation
            self._execute_merge_operation(df_sanitized, temp_table_name)
            
            # Log the ingestion
            log_query = f"""
            INSERT INTO {self.schema}.{self.log_table_name} 
            (DATA_START_DATE, DATA_END_DATE, FILENAME, IS_HISTORIC, RECORDS_PROCESSED, LOAD_TYPE)
            VALUES (%s, %s, %s, %s, %s, %s)
            """
            
            connection = self._get_connection()
            cursor = connection.cursor()
            cursor.execute(log_query, (
                date.strftime('%Y-%m-%d'),
                date.strftime('%Y-%m-%d'),
                filename,
                is_historic,
                len(df),
                'MERGE'
            ))
            connection.commit()
            cursor.close()
            
            # Clean up temporary table
            drop_temp_query = f"DROP TABLE IF EXISTS {temp_table_name}"
            self.execute_query(drop_temp_query)
            
            self.logger.info(f"Successfully loaded {len(df)} rows using MERGE operation")
            return True
            
        except Exception as e:
            self.logger.error(f"Error loading DataFrame to Snowflake: {str(e)}")
            # Rollback on error
            if self.connection:
                self.connection.rollback()
            return False
    
    def get_latest_ingestion_date(self) -> Optional[datetime]:
        """
        Get the latest ingestion date from the log table.
        
        Returns:
            Latest ingestion date or None if no data
        """
        try:
            query = f"""
            SELECT MAX(DATA_END_DATE) as LATEST_DATE
            FROM {self.schema}.{self.log_table_name}
            WHERE IS_HISTORIC = FALSE
            """
            
            result = self.execute_query(query)
            
            if len(result) > 0 and result['LATEST_DATE'].iloc[0] is not None:
                latest_date = result['LATEST_DATE'].iloc[0]
                if isinstance(latest_date, str):
                    return datetime.strptime(latest_date, '%Y-%m-%d')
                else:
                    return latest_date
            
            return None
        except Exception as e:
            self.logger.error(f"Error getting latest ingestion date: {str(e)}")
            return None
    
    def check_data_for_date(self, date: datetime) -> int:
        """
        Check how many records exist for a specific date.
        
        Args:
            date: Date to check
            
        Returns:
            Number of records for the date
        """
        try:
            query = f"""
            SELECT COUNT(*) as RECORD_COUNT
            FROM {self.schema}.{self.table_name}
            """
            
            result = self.execute_query(query)
            
            if len(result) > 0:
                return int(result['RECORD_COUNT'].iloc[0])
            
            return 0
        except Exception as e:
            # If table doesn't exist yet, return 0
            if "does not exist" in str(e).lower() or "object does not exist" in str(e).lower():
                return 0
            self.logger.error(f"Error checking data for date {date}: {str(e)}")
            return 0
    
    def get_table_statistics(self) -> Dict[str, Any]:
        """
        Get comprehensive table statistics.
        
        Returns:
            Dictionary with table statistics
        """
        try:
            stats = {}
            
            # Total record count
            count_query = f"SELECT COUNT(*) as TOTAL_RECORDS FROM {self.schema}.{self.table_name}"
            count_result = self.execute_query(count_query)
            stats['total_records'] = int(count_result['TOTAL_RECORDS'].iloc[0])
            
            # Date range
            date_query = f"""
            SELECT 
                MIN(INGESTION_TIMESTAMP) as EARLIEST_INGESTION,
                MAX(INGESTION_TIMESTAMP) as LATEST_INGESTION,
                MAX(LAST_UPDATED) as LATEST_UPDATE
            FROM {self.schema}.{self.table_name}
            """
            date_result = self.execute_query(date_query)
            if len(date_result) > 0:
                stats['earliest_ingestion'] = date_result['EARLIEST_INGESTION'].iloc[0]
                stats['latest_ingestion'] = date_result['LATEST_INGESTION'].iloc[0]
                stats['latest_update'] = date_result['LATEST_UPDATE'].iloc[0]
            
            # Load statistics from log table
            log_query = f"""
            SELECT 
                COUNT(*) as TOTAL_LOADS,
                SUM(RECORDS_PROCESSED) as TOTAL_RECORDS_PROCESSED,
                COUNT(CASE WHEN IS_HISTORIC = TRUE THEN 1 END) as HISTORIC_LOADS,
                COUNT(CASE WHEN IS_HISTORIC = FALSE THEN 1 END) as INCREMENTAL_LOADS
            FROM {self.schema}.{self.log_table_name}
            """
            log_result = self.execute_query(log_query)
            if len(log_result) > 0:
                stats['total_loads'] = int(log_result['TOTAL_LOADS'].iloc[0])
                stats['total_records_processed'] = int(log_result['TOTAL_RECORDS_PROCESSED'].iloc[0])
                stats['historic_loads'] = int(log_result['HISTORIC_LOADS'].iloc[0])
                stats['incremental_loads'] = int(log_result['INCREMENTAL_LOADS'].iloc[0])
            
            return stats
            
        except Exception as e:
            self.logger.error(f"Error getting table statistics: {str(e)}")
            return {}
    
    def close_connection(self):
        """
        Close the Snowflake connection.
        """
        if self.connection:
            try:
                self.connection.close()
                self.connection = None
                self.logger.info("Snowflake connection closed")
            except Exception as e:
                self.logger.error(f"Error closing Snowflake connection: {str(e)}")
    
    def __del__(self):
        """
        Destructor to ensure connection is closed.
        """
        self.close_connection()

