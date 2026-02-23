"""
Pipeline Validation Module

This module validates the pipeline functionality, testing the API connection,
data extraction, Azure Blob Storage, and Snowflake integration.

Author: Platform Engineer
Date: June 2025
"""

import logging
import json
import os
from typing import Dict, List, Optional, Any, Union
from datetime import datetime, timedelta
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.dbutils import DBUtils

from api_connection import CTMApiClient
from data_extraction import DataExtractor
from azure_storage import AzureBlobStorage
from snowflake_integration import SnowflakeIntegration
from pipeline_orchestration import PipelineOrchestrator

class PipelineValidator:
    """Validates the pipeline functionality."""
    
    def __init__(self, secrets_scope: str = "keyvault-scope"):
        """
        Initialize the pipeline validator.
        
        Args:
            secrets_scope: Databricks secrets scope name
        """
        self.logger = logging.getLogger(__name__)
        self.secrets_scope = secrets_scope
        
        # Initialize Spark session for Databricks utilities
        self.spark = SparkSession.builder.getOrCreate()
        self.dbutils = DBUtils(self.spark)
        
        # Initialize components
        self.api_client = CTMApiClient(secrets_scope=secrets_scope)
        self.data_extractor = DataExtractor(api_client=self.api_client, secrets_scope=secrets_scope)
        self.storage = AzureBlobStorage(secrets_scope=secrets_scope)
        self.snowflake = SnowflakeIntegration(secrets_scope=secrets_scope)
        self.orchestrator = PipelineOrchestrator(secrets_scope=secrets_scope)
        
        self.logger.info("Initialized pipeline validator")
    
    def validate_api_connection(self) -> Dict[str, Any]:
        """
        Validate the API connection.
        
        Returns:
            Dictionary with validation results
        """
        self.logger.info("Validating API connection")
        
        try:
            # Test getting calls for yesterday
            calls = self.api_client.get_calls_for_yesterday()
            
            result = {
                "success": True,
                "call_count": len(calls),
                "message": f"Successfully retrieved {len(calls)} calls from yesterday"
            }
            
            self.logger.info(f"API connection validation: {result}")
            return result
            
        except Exception as e:
            self.logger.error(f"API connection validation failed: {str(e)}")
            return {
                "success": False,
                "error": str(e),
                "message": "Failed to connect to API"
            }
    
    def validate_data_extraction(self) -> Dict[str, Any]:
        """
        Validate the data extraction.
        
        Returns:
            Dictionary with validation results
        """
        self.logger.info("Validating data extraction")
        
        try:
            # Test extracting data for yesterday
            df = self.data_extractor.extract_yesterday_data()
            
            # Check if data was normalized correctly
            column_count = len(df.columns)
            has_called_at = 'called_at' in df.columns
            has_call_data = 'call_data' in df.columns
            
            result = {
                "success": True,
                "record_count": len(df),
                "column_count": column_count,
                "has_called_at": has_called_at,
                "has_call_data": has_call_data,
                "message": f"Successfully extracted and normalized {len(df)} records with {column_count} columns"
            }
            
            self.logger.info(f"Data extraction validation: {result}")
            return result
            
        except Exception as e:
            self.logger.error(f"Data extraction validation failed: {str(e)}")
            return {
                "success": False,
                "error": str(e),
                "message": "Failed to extract data"
            }
    
    def validate_azure_storage(self) -> Dict[str, Any]:
        """
        Validate the Azure Blob Storage integration.
        
        Returns:
            Dictionary with validation results
        """
        self.logger.info("Validating Azure Blob Storage integration")
        
        try:
            # Create a test DataFrame
            test_data = {
                'id': [1, 2, 3],
                'name': ['Test 1', 'Test 2', 'Test 3'],
                'timestamp': [datetime.now().isoformat()] * 3
            }
            test_df = pd.DataFrame(test_data)
            
            # Save to blob
            test_date = datetime.now()
            test_filename = f"validation_test_{test_date.strftime('%Y%m%d%H%M%S')}.parquet"
            blob_path = self.storage.save_dataframe_to_blob(test_df, test_date, test_filename)
            
            # Read back from blob
            read_df = self.storage.read_dataframe_from_blob(test_date, test_filename)
            
            # Verify data
            records_match = len(read_df) == len(test_df)
            
            result = {
                "success": records_match,
                "blob_path": blob_path,
                "record_count": len(read_df),
                "message": f"Successfully saved and read {len(read_df)} records from blob"
            }
            
            # Clean up test blob
            self.storage.delete_blob(test_date, test_filename)
            
            self.logger.info(f"Azure Storage validation: {result}")
            return result
            
        except Exception as e:
            self.logger.error(f"Azure Storage validation failed: {str(e)}")
            return {
                "success": False,
                "error": str(e),
                "message": "Failed to validate Azure Storage"
            }
    
    def validate_snowflake_integration(self) -> Dict[str, Any]:
        """
        Validate the Snowflake integration.
        
        Returns:
            Dictionary with validation results
        """
        self.logger.info("Validating Snowflake integration")
        
        try:
            # Ensure tables exist
            self.snowflake.create_table_if_not_exists()
            self.snowflake.ensure_log_table_exists()
            
            # Execute a simple query
            query = f"SELECT COUNT(*) as record_count FROM {self.snowflake.schema}.{self.snowflake.table_name}"
            result_df = self.snowflake.execute_query(query)
            
            record_count = int(result_df['record_count'].iloc[0])
            
            result = {
                "success": True,
                "record_count": record_count,
                "message": f"Successfully connected to Snowflake and found {record_count} records"
            }
            
            self.logger.info(f"Snowflake integration validation: {result}")
            return result
            
        except Exception as e:
            self.logger.error(f"Snowflake integration validation failed: {str(e)}")
            return {
                "success": False,
                "error": str(e),
                "message": "Failed to validate Snowflake integration"
            }
    
    def validate_incremental_load(self) -> Dict[str, Any]:
        """
        Validate the incremental load process.
        
        Returns:
            Dictionary with validation results
        """
        self.logger.info("Validating incremental load process")
        
        try:
            # Run incremental load for yesterday
            result = self.orchestrator.run_daily_incremental_load()
            
            self.logger.info(f"Incremental load validation: {result}")
            return result
            
        except Exception as e:
            self.logger.error(f"Incremental load validation failed: {str(e)}")
            return {
                "success": False,
                "error": str(e),
                "message": "Failed to validate incremental load"
            }
    
    def validate_historical_load(self, days: int = 7) -> Dict[str, Any]:
        """
        Validate the historical load process.
        
        Args:
            days: Number of days to load
            
        Returns:
            Dictionary with validation results
        """
        self.logger.info(f"Validating historical load process for {days} days")
        
        try:
            # Calculate date range
            end_date = datetime.now() - timedelta(days=1)  # Yesterday
            start_date = end_date - timedelta(days=days-1)  # days ago
            
            # Run historical load
            result = self.orchestrator.run_historical_load(start_date, end_date)
            
            self.logger.info(f"Historical load validation: {result}")
            return result
            
        except Exception as e:
            self.logger.error(f"Historical load validation failed: {str(e)}")
            return {
                "success": False,
                "error": str(e),
                "message": "Failed to validate historical load"
            }
    
    def run_full_validation(self) -> Dict[str, Any]:
        """
        Run a full validation of all pipeline components.
        
        Returns:
            Dictionary with validation results
        """
        self.logger.info("Running full pipeline validation")
        
        results = {
            "api_connection": self.validate_api_connection(),
            "data_extraction": self.validate_data_extraction(),
            "azure_storage": self.validate_azure_storage(),
            "snowflake_integration": self.validate_snowflake_integration(),
            "incremental_load": self.validate_incremental_load()
        }
        
        # Calculate overall success
        overall_success = all(result["success"] for result in results.values())
        
        results["overall_success"] = overall_success
        results["timestamp"] = datetime.now().isoformat()
        
        self.logger.info(f"Full validation completed: overall_success={overall_success}")
        return results
    
    def save_validation_results(self, results: Dict[str, Any], file_path: str) -> None:
        """
        Save validation results to a file.
        
        Args:
            results: Validation results
            file_path: Path to save results
        """
        self.logger.info(f"Saving validation results to {file_path}")
        
        try:
            with open(file_path, 'w') as f:
                json.dump(results, f, indent=2, default=str)
            self.logger.info("Validation results saved successfully")
        except Exception as e:
            self.logger.error(f"Error saving validation results: {str(e)}")
