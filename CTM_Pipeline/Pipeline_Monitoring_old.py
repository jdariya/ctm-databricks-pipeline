# Databricks notebook source
# Pipeline Monitoring Notebook

# COMMAND ----------
# Imports
import logging
import json
from datetime import datetime, timedelta

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# COMMAND ----------
# Import pipeline modules
from pipeline_orchestration import PipelineOrchestrator

# COMMAND ----------
# Initialize orchestrator
orchestrator = PipelineOrchestrator(secrets_scope="keyvault-scope")

# COMMAND ----------
# Get pipeline status
status = orchestrator.get_pipeline_status()

# COMMAND ----------
# Display status
print(f"Pipeline Status: {status['status']}")
print(f"Last Ingestion Date: {status.get('last_ingestion_date', 'Unknown')}")
print(f"Yesterday Loaded: {status.get('yesterday_loaded', False)}")
print(f"Yesterday Record Count: {status.get('yesterday_record_count', 0)}")
print(f"Days Behind: {status.get('days_behind', 'Unknown')}")

# COMMAND ----------
# Check for data quality issues
from snowflake_integration import SnowflakeIntegration

snowflake = SnowflakeIntegration(secrets_scope="keyvault-scope")

# Check for null values in key fields
null_check_query = f"""
SELECT COUNT(*) as null_count
FROM {snowflake.schema}.{snowflake.table_name}
WHERE ID IS NULL OR called_at IS NULL
"""

null_result = snowflake.execute_query(null_check_query)
null_count = int(null_result['null_count'].iloc[0]) if not null_result.empty and 'null_count' in null_result.columns else 0

print(f"Records with null key fields: {null_count}")

# COMMAND ----------
# Save monitoring results
monitoring_results = {
    "timestamp": datetime.now().isoformat(),
    "pipeline_status": status,
    "data_quality": {
        "null_key_fields": null_count
    }
}

result_path = f"/FileStore/ctm_pipeline/monitoring_results_{datetime.now().strftime('%Y%m%d')}.json"
dbutils.fs.put(result_path, json.dumps(monitoring_results, indent=2, default=str), overwrite=True)
print(f"Monitoring results saved to: {result_path}")
