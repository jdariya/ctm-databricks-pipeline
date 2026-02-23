"""
Azure Blob Storage Integration Module

This module handles the integration with Azure Blob Storage for storing
CallTrackingMetrics data in a partitioned structure.

Author: Platform Engineer
Date: June 2025
"""

import logging
import os
from datetime import datetime
import pandas as pd
from typing import Optional, Dict, Any

class AzureBlobStorage:
    """
    Class for Azure Blob Storage integration.
    """
    
    def __init__(self, secrets_scope: str = "keyvault-scope", dbutils=None):
        """
        Initialize Azure Blob Storage integration.
        
        Args:
            secrets_scope: Databricks secrets scope name
            dbutils: Databricks utilities object (passed from notebook)
        """
        self.logger = logging.getLogger(__name__)
        self.secrets_scope = secrets_scope
        
        # Store dbutils if provided
        self.dbutils = dbutils
        
        # Initialize storage settings
        self.container_name = "call_trackingmetrics"
        self.connection_string = self._get_connection_string()
        
        self.logger.info(f"Initialized Azure Blob Storage integration for container: {self.container_name}")
    
    def _get_connection_string(self) -> str:
        """
        Get Azure Storage connection string from Databricks secrets.
        
        Returns:
            Azure Storage connection string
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
                    # Fallback to environment variable if dbutils is not available
                    fallback_conn_str = os.environ.get("AzureWebJobsStorage", "")
                    if fallback_conn_str:
                        self.logger.info("Using connection string from environment variable")
                        return fallback_conn_str
                    else:
                        # Use the provided connection string directly
                        return "DefaultEndpointsProtocol=https;AccountName=storglakehousedev;AccountKey=L7vn83cG8ij/ZzSUSGGjeenLd44ODfKtE9Jrttss+VomK7fT19pLyCUqN5TpDKcAVw6Bizj+R4S2c0zM8w==;EndpointSuffix=core.windows.net"
            
            # Get connection string from secrets
            connection_string = self.dbutils.secrets.get(scope=self.secrets_scope, key="AzureWebJobsStorage")
            self.logger.info("Successfully retrieved connection string from secrets")
            return connection_string
        except Exception as e:
            self.logger.warning(f"Error retrieving secret AzureWebJobsStorage from scope {self.secrets_scope}: {str(e)}")
            # Fallback to environment variable if secret retrieval fails
            fallback_conn_str = os.environ.get("AzureWebJobsStorage", "")
            if fallback_conn_str:
                self.logger.info("Using connection string from environment variable")
                return fallback_conn_str
            else:
                # Use the provided connection string directly as last resort
                self.logger.info("Using hardcoded connection string as fallback")
                return "DefaultEndpointsProtocol=https;AccountName=storglakehousedev;AccountKey=L7vn83cG8ij/ZzSUSGGjeenLd44ODfKtE9Jrttss+VomK7fT19pLyCUqN5TpDKcAVw6Bizj+R4S2c0zM8w==;EndpointSuffix=core.windows.net"
    
    def _get_blob_service_client(self):
        """
        Get Azure Blob Service client.
        
        Returns:
            BlobServiceClient object
        """
        try:
            from azure.storage.blob import BlobServiceClient
            
            # Log connection string info (without exposing the key)
            if "AccountName=storglakehousedev" in self.connection_string:
                self.logger.info("Using connection string for account: storglakehousedev")
            else:
                self.logger.warning("Connection string may not be for the expected storage account")
            
            # Create the BlobServiceClient
            blob_service_client = BlobServiceClient.from_connection_string(self.connection_string)
            return blob_service_client
        except Exception as e:
            self.logger.error(f"Error creating BlobServiceClient: {str(e)}")
            raise
    
    def _get_container_client(self):
        """
        Get container client for the CallTrackingMetrics container.
        
        Returns:
            ContainerClient object
        """
        try:
            blob_service_client = self._get_blob_service_client()
            container_client = blob_service_client.get_container_client(self.container_name)
            
            # Test if container exists by attempting to get properties
            try:
                container_client.get_container_properties()
                self.logger.info(f"Container {self.container_name} exists and is accessible")
            except Exception as container_error:
                if "ContainerNotFound" in str(container_error):
                    self.logger.info(f"Container {self.container_name} does not exist, creating...")
                    container_client = blob_service_client.create_container(self.container_name)
                else:
                    # Re-raise if it's not a "not found" error
                    raise container_error
            
            return container_client
        except Exception as e:
            self.logger.error(f"Error getting container client: {str(e)}")
            raise
    
    def _get_blob_path(self, date: datetime, filename: str) -> str:
        """
        Get blob path with year/month/day partitioning.
        
        Args:
            date: Date for partitioning
            filename: Filename
            
        Returns:
            Full blob path
        """
        year = date.strftime("%Y")
        month = date.strftime("%m")
        day = date.strftime("%d")
        
        return f"year={year}/month={month}/day={day}/{filename}"
    
    def save_dataframe_to_blob(self, df: pd.DataFrame, date: datetime, filename: str) -> str:
        """
        Save DataFrame to Azure Blob Storage with partitioning.
        
        Args:
            df: DataFrame to save
            date: Date for partitioning
            filename: Filename
            
        Returns:
            Full blob path
        """
        try:
            import io
            import pyarrow as pa
            import pyarrow.parquet as pq
            
            self.logger.info(f"Saving DataFrame with {len(df)} rows to blob storage")
            
            # Get blob path with partitioning
            blob_path = self._get_blob_path(date, filename)
            
            # Convert DataFrame to parquet bytes
            table = pa.Table.from_pandas(df)
            buffer = io.BytesIO()
            pq.write_table(table, buffer)
            buffer.seek(0)
            
            # Upload to blob storage
            container_client = self._get_container_client()
            blob_client = container_client.upload_blob(name=blob_path, data=buffer, overwrite=True)
            
            self.logger.info(f"Successfully saved DataFrame to blob: {blob_path}")
            return blob_path
        except Exception as e:
            self.logger.error(f"Error saving DataFrame to blob: {str(e)}")
            raise
    
    def read_dataframe_from_blob(self, date: datetime, filename: str) -> pd.DataFrame:
        """
        Read DataFrame from Azure Blob Storage.
        
        Args:
            date: Date for partitioning
            filename: Filename
            
        Returns:
            DataFrame
        """
        try:
            import io
            import pyarrow.parquet as pq
            
            # Get blob path with partitioning
            blob_path = self._get_blob_path(date, filename)
            
            self.logger.info(f"Reading DataFrame from blob: {blob_path}")
            
            # Download blob
            container_client = self._get_container_client()
            blob_client = container_client.get_blob_client(blob_path)
            
            # Read into DataFrame
            stream = io.BytesIO()
            stream.write(blob_client.download_blob().readall())
            stream.seek(0)
            
            df = pq.read_table(stream).to_pandas()
            
            self.logger.info(f"Successfully read DataFrame with {len(df)} rows from blob")
            return df
        except Exception as e:
            self.logger.error(f"Error reading DataFrame from blob: {str(e)}")
            raise
    
    def delete_blob(self, date: datetime, filename: str) -> bool:
        """
        Delete blob from Azure Blob Storage.
        
        Args:
            date: Date for partitioning
            filename: Filename
            
        Returns:
            True if successful, False otherwise
        """
        try:
            # Get blob path with partitioning
            blob_path = self._get_blob_path(date, filename)
            
            self.logger.info(f"Deleting blob: {blob_path}")
            
            # Delete blob
            container_client = self._get_container_client()
            blob_client = container_client.get_blob_client(blob_path)
            blob_client.delete_blob()
            
            self.logger.info(f"Successfully deleted blob: {blob_path}")
            return True
        except Exception as e:
            self.logger.error(f"Error deleting blob: {str(e)}")
            return False
    
    def list_blobs_for_date(self, date: datetime) -> list:
        """
        List all blobs for a specific date.
        
        Args:
            date: Date to list blobs for
            
        Returns:
            List of blob names
        """
        try:
            # Get prefix for date
            year = date.strftime("%Y")
            month = date.strftime("%m")
            day = date.strftime("%d")
            prefix = f"year={year}/month={month}/day={day}/"
            
            self.logger.info(f"Listing blobs with prefix: {prefix}")
            
            # List blobs
            container_client = self._get_container_client()
            blobs = container_client.list_blobs(name_starts_with=prefix)
            
            # Extract names
            blob_names = [blob.name for blob in blobs]
            
            self.logger.info(f"Found {len(blob_names)} blobs for date {date.strftime('%Y-%m-%d')}")
            return blob_names
        except Exception as e:
            self.logger.error(f"Error listing blobs: {str(e)}")
            raise

