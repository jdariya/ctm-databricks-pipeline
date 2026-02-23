# Databricks notebook source
# Databricks Notebook for Pipeline Validation

# COMMAND ----------
# Setup and imports
import logging
import json
import os
from datetime import datetime, timedelta
import pandas as pd

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# COMMAND ----------
# Import pipeline modules
# Note: In Databricks, these imports will work as the notebook is in the same directory as the modules
from api_connection import CTMApiClient
from data_extraction import DataExtractor
from azure_storage import AzureBlobStorage
from snowflake_integration import SnowflakeIntegration
from pipeline_orchestration import PipelineOrchestrator

# COMMAND ----------
# Test API Connection
def test_api_connection():
    """Test the API connection with credentials from Databricks Secrets."""
    logger.info("Testing API connection...")
    
    try:
        # Initialize API client using Databricks Secrets
        api_client = CTMApiClient(secrets_scope="keyvault-scope")
        
        # Test getting calls for yesterday
        calls = api_client.get_calls_for_yesterday()
        
        print(f"API connection successful! Retrieved {len(calls)} calls.")
        print(f"First call ID: {calls[0]['id'] if calls else 'N/A'}")
        
        return {
            "success": True,
            "call_count": len(calls),
            "message": f"Successfully retrieved {len(calls)} calls from yesterday"
        }
        
    except Exception as e:
        print(f"API connection failed: {str(e)}")
        return {
            "success": False,
            "error": str(e),
            "message": "Failed to connect to API"
        }

# COMMAND ----------
# Test Data Extraction
def test_data_extraction():
    """Test the data extraction with credentials from Databricks Secrets."""
    logger.info("Testing data extraction...")
    
    try:
        # Initialize API client
        api_client = CTMApiClient(secrets_scope="keyvault-scope")
        
        # Initialize data extractor
        data_extractor = DataExtractor(api_client=api_client, secrets_scope="keyvault-scope")
        
        # Test extracting data for yesterday
        df = data_extractor.extract_yesterday_data()
        
        print(f"Data extraction successful! Extracted {len(df)} records with {len(df.columns)} columns.")
        print(f"Columns: {', '.join(df.columns[:10])}...")
        
        # Display sample data
        display(df.head(5))
        
        return {
            "success": True,
            "record_count": len(df),
            "column_count": len(df.columns),
            "message": f"Successfully extracted and normalized {len(df)} records with {len(df.columns)} columns"
        }
        
    except Exception as e:
        print(f"Data extraction failed: {str(e)}")
        return {
            "success": False,
            "error": str(e),
            "message": "Failed to extract data"
        }

# COMMAND ----------
# Test Azure Blob Storage
def test_azure_storage():
    """Test the Azure Blob Storage integration with credentials from Databricks Secrets."""
    logger.info("Testing Azure Blob Storage integration...")
    
    try:
        # Initialize Azure Blob Storage
        storage = AzureBlobStorage(secrets_scope="keyvault-scope")
        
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
        blob_path = storage.save_dataframe_to_blob(test_df, test_date, test_filename)
        
        # Read back from blob
        read_df = storage.read_dataframe_from_blob(test_date, test_filename)
        
        # Verify data
        records_match = len(read_df) == len(test_df)
        
        print(f"Azure Storage test {'successful' if records_match else 'failed'}!")
        print(f"Blob path: {blob_path}")
        print(f"Records: {len(read_df)}")
        
        # Display read data
        display(read_df)
        
        # Clean up test blob
        storage.delete_blob(test_date, test_filename)
        
        return {
            "success": records_match,
            "blob_path": blob_path,
            "record_count": len(read_df),
            "message": f"Successfully saved and read {len(read_df)} records from blob"
        }
        
    except Exception as e:
        print(f"Azure Storage test failed: {str(e)}")
        return {
            "success": False,
            "error": str(e),
            "message": "Failed to test Azure Storage"
        }

# COMMAND ----------
# Test Snowflake Integration
def test_snowflake_integration():
    """Test the Snowflake integration with credentials from Databricks Secrets."""
    logger.info("Testing Snowflake integration...")
    
    try:
        # Initialize Snowflake integration
        snowflake = SnowflakeIntegration(secrets_scope="keyvault-scope")
        
        # Ensure tables exist
        snowflake.create_table_if_not_exists()
        snowflake.ensure_log_table_exists()
        
        # Execute a simple query
        query = f"SELECT COUNT(*) as record_count FROM {snowflake.schema}.{snowflake.table_name}"
        result_df = snowflake.execute_query(query)
        
        # Check if result_df has data and the column exists
        if len(result_df) > 0 and 'RECORD_COUNT' in result_df.columns:
            record_count = int(result_df['RECORD_COUNT'].iloc[0])
        elif len(result_df) > 0 and 'record_count' in result_df.columns:
            record_count = int(result_df['record_count'].iloc[0])
        else:
            # Fallback - just check if we got a result
            record_count = len(result_df)
        
        print(f"Snowflake integration successful! Found {record_count} records.")
        print(f"Connected to: {snowflake.account}, database: {snowflake.database}, schema: {snowflake.schema}")
        
        # Display query result
        display(result_df)
        
        return {
            "success": True,
            "record_count": record_count,
            "message": f"Successfully connected to Snowflake and found {record_count} records"
        }
        
    except Exception as e:
        print(f"Snowflake integration failed: {str(e)}")
        return {
            "success": False,
            "error": str(e),
            "message": "Failed to connect to Snowflake"
        }

# COMMAND ----------
# Test End-to-End Pipeline
def test_pipeline():
    """Test the end-to-end pipeline with credentials from Databricks Secrets."""
    logger.info("Testing end-to-end pipeline...")
    
    try:
        # Initialize orchestrator
        orchestrator = PipelineOrchestrator(secrets_scope="keyvault-scope")
        
        # Run incremental load for yesterday
        result = orchestrator.run_daily_incremental_load()
        
        print(f"Pipeline test {'successful' if result['success'] else 'failed'}!")
        print(f"Loaded {result.get('records', 0)} records for {result.get('date', 'unknown date')}")
        
        return result
        
    except Exception as e:
        print(f"Pipeline test failed: {str(e)}")
        return {
            "success": False,
            "error": str(e),
            "message": "Failed to run pipeline"
        }

# COMMAND ----------
# Run all tests
api_result = test_api_connection()

if api_result["success"]:
    extraction_result = test_data_extraction()
else:
    extraction_result = {
        "success": False,
        "message": "Skipped due to API connection failure"
    }

if extraction_result["success"]:
    storage_result = test_azure_storage()
else:
    storage_result = {
        "success": False,
        "message": "Skipped due to data extraction failure"
    }

if storage_result["success"]:
    snowflake_result = test_snowflake_integration()
else:
    snowflake_result = {
        "success": False,
        "message": "Skipped due to Azure Storage failure"
    }

if all([api_result["success"], extraction_result["success"], storage_result["success"], snowflake_result["success"]]):
    pipeline_result = test_pipeline()
else:
    pipeline_result = {
        "success": False,
        "message": "Skipped due to component failures"
    }

# COMMAND ----------
# Compile and display results
results = {
    "api_connection": api_result,
    "data_extraction": extraction_result,
    "azure_storage": storage_result,
    "snowflake_integration": snowflake_result,
    "pipeline": pipeline_result,
    "overall_success": all([
        api_result["success"], 
        extraction_result["success"], 
        storage_result["success"], 
        snowflake_result["success"],
        pipeline_result["success"]
    ]),
    "timestamp": datetime.now().isoformat()
}

# Display results
for component, result in results.items():
    if component not in ['overall_success', 'timestamp']:
        success = result.get('success', False)
        message = result.get('message', 'No message')
        print(f"{component}: {'✅ PASS' if success else '❌ FAIL'} - {message}")

print(f"\nOverall validation: {'✅ PASS' if results['overall_success'] else '❌ FAIL'}")

# Save results to DBFS
dbutils.fs.put("/FileStore/validation_results.json", json.dumps(results, indent=2, default=str), overwrite=True)
print(f"Results saved to DBFS: /FileStore/validation_results.json")

