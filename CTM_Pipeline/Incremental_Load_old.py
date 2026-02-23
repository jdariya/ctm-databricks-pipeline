# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # Incremental Load Notebook - MERGE-Based Implementation
# MAGIC 
# MAGIC This notebook performs daily incremental data loading using MERGE operations.
# MAGIC 
# MAGIC **Key Features:**
# MAGIC - Uses MERGE operations to handle duplicates safely
# MAGIC - Can be re-run for the same date without creating duplicates
# MAGIC - Automatically defaults to yesterday's data
# MAGIC - Provides comprehensive logging and validation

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
# Get parameters
# These can be provided when running as a job
dbutils.widgets.text("date", "", "Date (YYYY-MM-DD, leave empty for yesterday)")

date_str = dbutils.widgets.get("date")

# Default to yesterday if not specified
if not date_str:
    date = datetime.now() - timedelta(days=1)  # Yesterday
    print(f"No date specified, using yesterday: {date.strftime('%Y-%m-%d')}")
else:
    date = datetime.strptime(date_str, '%Y-%m-%d')
    print(f"Using specified date: {date.strftime('%Y-%m-%d')}")

print(f"Running incremental load for: {date.strftime('%Y-%m-%d')}")

# COMMAND ----------
# Initialize orchestrator
orchestrator = PipelineOrchestrator(secrets_scope="keyvault-scope")

# COMMAND ----------
# Get pipeline status before load
print("📊 Getting pipeline status before load...")
status_before = orchestrator.get_pipeline_status()

print(f"Pipeline Status: {status_before.get('status', 'unknown')}")
print(f"Last Ingestion Date: {status_before.get('last_ingestion_date', 'unknown')}")
print(f"Total Records Before: {status_before.get('table_statistics', {}).get('total_records', 0):,}")

# COMMAND ----------
# Run incremental load
print(f"\n🔄 Running incremental load for {date.strftime('%Y-%m-%d')}...")
result = orchestrator.run_incremental_load(date)

# COMMAND ----------
# Display results
print(f"\n{'='*60}")
print(f"INCREMENTAL LOAD RESULTS")
print(f"{'='*60}")

print(f"Status: {'✅ SUCCESS' if result['success'] else '❌ FAILED'}")
print(f"Date: {result.get('date', 'unknown')}")
print(f"Load Type: {result.get('load_type', 'unknown')}")
print(f"Records Processed: {result.get('records', 0):,}")

if result.get('blob_path'):
    print(f"Blob Path: {result.get('blob_path')}")

print(f"Snowflake Loaded: {'✅' if result.get('snowflake_loaded', False) else '❌'}")
print(f"Message: {result.get('message', 'No message')}")

# COMMAND ----------
# Get pipeline status after load
if result['success']:
    print(f"\n📊 Getting pipeline status after load...")
    status_after = orchestrator.get_pipeline_status()
    
    print(f"Pipeline Status: {status_after.get('status', 'unknown')}")
    print(f"Last Ingestion Date: {status_after.get('last_ingestion_date', 'unknown')}")
    print(f"Total Records After: {status_after.get('table_statistics', {}).get('total_records', 0):,}")
    
    # Calculate change
    records_before = status_before.get('table_statistics', {}).get('total_records', 0)
    records_after = status_after.get('table_statistics', {}).get('total_records', 0)
    net_change = records_after - records_before
    
    print(f"\n📈 CHANGE SUMMARY:")
    print(f"Records Before: {records_before:,}")
    print(f"Records After: {records_after:,}")
    print(f"Net Change: {net_change:,}")
    
    if net_change == result.get('records', 0):
        print("✅ Record count change matches processed records (no duplicates)")
    elif net_change < result.get('records', 0):
        print("🔄 Some records were updates (MERGE operation working correctly)")
    else:
        print("⚠️ Unexpected record count change")

# COMMAND ----------
# Run data integrity validation
print(f"\n{'='*60}")
print(f"DATA INTEGRITY VALIDATION")
print(f"{'='*60}")

validation_result = orchestrator.validate_data_integrity()

if validation_result['success']:
    print("✅ Data integrity validation PASSED")
else:
    print("❌ Data integrity validation FAILED")

# Display validation checks
for check_name, check_result in validation_result.get('checks', {}).items():
    status_icon = "✅" if check_result['status'] == 'pass' else "⚠️" if check_result['status'] == 'warning' else "❌"
    print(f"{status_icon} {check_name}: {check_result['status']}")

# Display warnings and errors
if validation_result.get('warnings'):
    print(f"\n⚠️ WARNINGS:")
    for warning in validation_result['warnings']:
        print(f"  - {warning}")

if validation_result.get('errors'):
    print(f"\n❌ ERRORS:")
    for error in validation_result['errors']:
        print(f"  - {error}")

# COMMAND ----------
# Save results to DBFS
timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
result_path = f"/FileStore/ctm_pipeline/incremental_load_results_{timestamp}.json"

# Combine all results
combined_results = {
    "load_result": result,
    "validation_result": validation_result,
    "status_before": status_before,
    "status_after": status_after if result['success'] else None,
    "execution_timestamp": timestamp,
    "target_date": date.strftime('%Y-%m-%d')
}

dbutils.fs.put(result_path, json.dumps(combined_results, indent=2, default=str), overwrite=True)
print(f"\n💾 Results saved to: {result_path}")

# COMMAND ----------
# Display final summary
print(f"\n{'='*60}")
print(f"EXECUTION SUMMARY")
print(f"{'='*60}")

if result['success'] and validation_result['success']:
    print("🎉 OVERALL STATUS: SUCCESS")
    print("✅ Incremental load completed successfully")
    print("✅ Data integrity validation passed")
    print("✅ Safe to run again for same date if needed")
    
elif result['success'] and not validation_result['success']:
    print("⚠️ OVERALL STATUS: SUCCESS WITH WARNINGS")
    print("✅ Incremental load completed successfully")
    print("⚠️ Data integrity issues detected")
    
else:
    print("❌ OVERALL STATUS: FAILED")
    print("❌ Incremental load failed or data integrity issues")

if result['success']:
    final_count = status_after.get('table_statistics', {}).get('total_records', 0)
    if isinstance(final_count, (int, float)):
        print(f"\n📊 Final Record Count: {final_count:,}")
    else:
        print(f"\n📊 Final Record Count: {final_count}")

    
    # Check if pipeline is up to date
    if status_after.get('status') == 'up-to-date':
        print("✅ Pipeline is now up-to-date")
    else:
        days_behind = status_after.get('days_behind', 0)
        if days_behind:
            print(f"⚠️ Pipeline is still {days_behind} days behind")

# Return success status for job
dbutils.notebook.exit(json.dumps({
    "success": result['success'] and validation_result['success'],
    "date": date.strftime('%Y-%m-%d'),
    "records_processed": result.get('records', 0),
    "pipeline_status": status_after.get('status', 'unknown') if result['success'] else 'failed'
}))

