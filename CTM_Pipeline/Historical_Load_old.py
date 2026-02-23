# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # Historical Load Notebook - MERGE-Based Implementation
# MAGIC 
# MAGIC This notebook performs historical data loading using MERGE operations for safe data handling.
# MAGIC 
# MAGIC **Key Features:**
# MAGIC - Uses MERGE operations to handle duplicates safely
# MAGIC - Can be re-run multiple times without creating duplicates
# MAGIC - Suitable for both initial loads and rehydration
# MAGIC - Provides comprehensive statistics and validation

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
dbutils.widgets.text("start_date", "", "Start Date (YYYY-MM-DD)")
dbutils.widgets.text("end_date", "", "End Date (YYYY-MM-DD)")
dbutils.widgets.dropdown("load_type", "historical", ["historical", "rehydration"], "Load Type")

#Optional: if ever needed, define a date range of history to load using this block by uncommenting the below block and commenting the one above
# dbutils.widgets.text("start_date", "2025-06-19", "Start Date (YYYY-MM-DD)")
# dbutils.widgets.text("end_date", "2025-06-22", "End Date (YYYY-MM-DD)")
# dbutils.widgets.dropdown("load_type", "historical", ["historical", "rehydration"], "Load Type")

start_date_str = dbutils.widgets.get("start_date")
end_date_str = dbutils.widgets.get("end_date")
load_type = dbutils.widgets.get("load_type")

# Default to all available data if not specified
if not start_date_str:
    start_date = datetime(2023, 1, 1)  # Per CTM API team guidance
else:
    start_date = datetime.strptime(start_date_str, '%Y-%m-%d')

if not end_date_str:
    end_date = datetime.now() - timedelta(days=1)  # Yesterday
else:
    end_date = datetime.strptime(end_date_str, '%Y-%m-%d')

print(f"Running {load_type} load from {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')}")
print(f"Load type: {load_type}")

# COMMAND ----------
# Initialize orchestrator
orchestrator = PipelineOrchestrator(secrets_scope="keyvault-scope")

# COMMAND ----------
# Run the appropriate load type
if load_type == "rehydration":
    print("🔄 Running rehydration load (safe to re-run, uses MERGE operations)")
    result = orchestrator.run_rehydration_load(start_date, end_date)
else:
    print("📊 Running historical load (uses MERGE operations)")
    result = orchestrator.run_historical_load(start_date, end_date)

# COMMAND ----------
# Display results
print(f"\n{'='*60}")
print(f"LOAD RESULTS")
print(f"{'='*60}")

print(f"Status: {'✅ SUCCESS' if result['success'] else '❌ FAILED'}")
print(f"Load Type: {result.get('load_type', 'unknown')}")
print(f"Date Range: {result.get('start_date')} to {result.get('end_date')}")
print(f"Chunks Processed: {result.get('chunks', 0)}")

if result.get('chunks_failed', 0) > 0:
    print(f"⚠️ Chunks Failed: {result.get('chunks_failed', 0)}")
    print(f"Failed Chunks: {result.get('failed_chunks', [])}")

print(f"Records Processed: {result.get('total_records', 0):,}")

# Display table statistics if available
if 'table_statistics' in result:
    stats = result['table_statistics']
    print(f"\n📊 TABLE STATISTICS:")
    print(f"Total Records in Table: {stats.get('total_records', 0):,}")
    print(f"Total Loads: {stats.get('total_loads', 0)}")
    print(f"Historic Loads: {stats.get('historic_loads', 0)}")
    print(f"Incremental Loads: {stats.get('incremental_loads', 0)}")

# Display rehydration comparison if available
if load_type == "rehydration" and 'stats_before_rehydration' in result:
    before_stats = result['stats_before_rehydration']
    after_stats = result['stats_after_rehydration']
    
    print(f"\n🔄 REHYDRATION COMPARISON:")
    print(f"Records Before: {before_stats.get('total_records', 0):,}")
    print(f"Records After: {after_stats.get('total_records', 0):,}")
    print(f"Net Change: {after_stats.get('total_records', 0) - before_stats.get('total_records', 0):,}")

print(f"\nMessage: {result.get('message', 'No message')}")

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
result_path = f"/FileStore/ctm_pipeline/{load_type}_load_results_{timestamp}.json"

# Combine all results
combined_results = {
    "load_result": result,
    "validation_result": validation_result,
    "execution_timestamp": timestamp,
    "load_type": load_type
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
    print("✅ Load completed successfully")
    print("✅ Data integrity validation passed")
    
    if load_type == "rehydration":
        print("✅ Rehydration safe to run again if needed")
    else:
        print("✅ Historical data loaded with MERGE operations")
        
elif result['success'] and not validation_result['success']:
    print("⚠️ OVERALL STATUS: SUCCESS WITH WARNINGS")
    print("✅ Load completed successfully")
    print("⚠️ Data integrity issues detected")
    
else:
    print("❌ OVERALL STATUS: FAILED")
    print("❌ Load failed or data integrity issues")

final_count = result.get('table_statistics', {}).get('total_records', 'Unknown')
if isinstance(final_count, (int, float)):
    print(f"\n📊 Final Record Count: {final_count:,}")
else:
    print(f"\n📊 Final Record Count: {final_count}")


# Return success status for job
dbutils.notebook.exit(json.dumps({
    "success": result['success'] and validation_result['success'],
    "load_type": load_type,
    "records_processed": result.get('total_records', 0),
    "final_record_count": result.get('table_statistics', {}).get('total_records', 0)
}))

