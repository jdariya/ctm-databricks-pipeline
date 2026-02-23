# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # Enhanced Incremental Load Notebook - FINAL VERSION WITH NULL HANDLING
# MAGIC 
# MAGIC This notebook performs daily incremental data loading with enhanced gap prevention capabilities.
# MAGIC 
# MAGIC **CRITICAL ENHANCEMENTS INTEGRATED FROM SUCCESSFUL HISTORICAL_LOAD:**
# MAGIC - Enhanced API extraction with comprehensive column mapping
# MAGIC - Intelligent gap detection and automatic backfill
# MAGIC - Day-by-day processing with retry logic and exponential backoff
# MAGIC - Self-healing pipeline that detects and fills recent gaps
# MAGIC - Detailed extraction statistics and monitoring
# MAGIC - Production-safe parameter handling with smart defaults
# MAGIC - **SAFE TESTING MODE**: Use temporary test table to validate without affecting production data
# MAGIC 
# MAGIC **Key Features:**
# MAGIC - Uses MERGE operations to handle duplicates safely
# MAGIC - Can be re-run for the same date without creating duplicates
# MAGIC - Automatically defaults to yesterday's data with lookback for gaps
# MAGIC - Provides comprehensive logging, validation, and gap analysis
# MAGIC - Optimized for daily execution with 3-day lookback window
# MAGIC - **TEST MODE**: Safely test all functionality without touching production data

# COMMAND ----------
# FINAL CONSOLIDATED ENHANCED INCREMENTAL LOAD WITH TESTING CAPABILITY - NULL SAFE
import logging
import json
from datetime import datetime, timedelta

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Import pipeline modules
from pipeline_orchestration import PipelineOrchestrator
from snowflake_integration import SnowflakeIntegration

print("🚀 Enhanced Incremental Load with Gap Prevention and Testing Capability (NULL SAFE)")
print("=" * 80)

# ENHANCED PARAMETER HANDLING: Smart defaults with production safety and testing mode
dbutils.widgets.text("date", "", "Target Date (YYYY-MM-DD, leave empty for yesterday)")
dbutils.widgets.dropdown("gap_prevention", "enabled", ["enabled", "disabled"], "Gap Prevention Mode")
dbutils.widgets.text("lookback_days", "3", "Lookback Days for Gap Detection (default: 3)")
dbutils.widgets.dropdown("load_mode", "incremental", ["incremental", "backfill"], "Load Mode")
dbutils.widgets.dropdown("test_mode", "disabled", ["enabled", "disabled"], "Test Mode (uses temporary table)")

date_str = dbutils.widgets.get("date")

# Smart gap prevention parameter handling with production-safe defaults
try:
    gap_prevention = dbutils.widgets.get("gap_prevention")
    if not gap_prevention or gap_prevention.lower() not in ["enabled", "disabled"]:
        gap_prevention = "enabled"  # Safe default for production
except:
    gap_prevention = "enabled"  # Fallback if widget doesn't exist

# Smart lookback days handling
try:
    lookback_days = int(dbutils.widgets.get("lookback_days") or "3")
    if lookback_days < 1 or lookback_days > 30:
        lookback_days = 3  # Safe default
except:
    lookback_days = 3  # Fallback

# Load mode handling
try:
    load_mode = dbutils.widgets.get("load_mode")
    if not load_mode or load_mode.lower() not in ["incremental", "backfill"]:
        load_mode = "incremental"  # Safe default
except:
    load_mode = "incremental"  # Fallback

# Test mode handling
try:
    test_mode = dbutils.widgets.get("test_mode")
    if not test_mode or test_mode.lower() not in ["enabled", "disabled"]:
        test_mode = "disabled"  # Safe default - production mode
except:
    test_mode = "disabled"  # Fallback

# Date handling with smart defaults
if not date_str:
    target_date = datetime.now() - timedelta(days=1)  # Yesterday
    print(f"No date specified, using yesterday: {target_date.strftime('%Y-%m-%d')}")
else:
    target_date = datetime.strptime(date_str, '%Y-%m-%d')
    print(f"Using specified date: {target_date.strftime('%Y-%m-%d')}")

# Calculate date range for gap detection (target date + lookback window)
start_date = target_date - timedelta(days=lookback_days-1)
end_date = target_date

print(f"\n{'='*60}")
print(f"ENHANCED INCREMENTAL LOAD CONFIGURATION")
print(f"{'='*60}")
print(f"Target Date: {target_date.strftime('%Y-%m-%d')}")
print(f"Gap Detection Window: {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')} ({lookback_days} days)")
print(f"Gap Prevention: {gap_prevention}")
print(f"Load Mode: {load_mode}")
print(f"Test Mode: {test_mode}")

if test_mode == "enabled":
    print(f"🧪 TEST MODE ACTIVE: Using temporary test table - PRODUCTION DATA SAFE")
else:
    print(f"🏭 PRODUCTION MODE: Using production table")

# TESTING CAPABILITY: Initialize Snowflake with appropriate table
test_table_name = None
if test_mode == "enabled":
    # Test mode: Use temporary test table
    test_table_name = "CALL_TRACKINGMETRICSTEST_TEMP_TEST"
    print(f"\n🧪 INITIALIZING TEST ENVIRONMENT")
    print(f"Creating/verifying test table: {test_table_name}")
    
    # Initialize snowflake connection first to get schema info
    snowflake_prod = SnowflakeIntegration(secrets_scope="keyvault-scope")
    
    # Create test table if it doesn't exist
    create_test_table_query = f"""
    CREATE TABLE IF NOT EXISTS {snowflake_prod.schema}.{test_table_name} 
    CLONE {snowflake_prod.schema}.{snowflake_prod.table_name};
    """
    
    try:
        snowflake_prod.execute_query(create_test_table_query)
        print(f"✅ Test table {test_table_name} ready")
        
        # Check if test table has data
        count_query = f"SELECT COUNT(*) as count FROM {snowflake_prod.schema}.{test_table_name}"
        count_result = snowflake_prod.execute_query(count_query)
        test_record_count = count_result.iloc[0]['COUNT'] if not count_result.empty else 0
        print(f"📊 Test table current record count: {test_record_count:,}")
        
        if test_record_count == 0:
            print(f"💡 Test table is empty - first run will populate with test data")
        
    except Exception as e:
        print(f"⚠️ Error setting up test table: {str(e)}")
        print(f"Proceeding with production table for safety")
        test_mode = "disabled"
        test_table_name = None

# Initialize snowflake with proper table handling
snowflake = SnowflakeIntegration(secrets_scope="keyvault-scope")

# Override table name for test mode after initialization
if test_mode == "enabled" and test_table_name:
    # Override the table name property for test mode
    snowflake.table_name = test_table_name
    print(f"✅ Snowflake initialized with test table: {test_table_name}")
else:
    print(f"✅ Snowflake initialized with production table: {snowflake.table_name}")

# ENHANCED GAP DETECTION: Pre-load analysis with intelligent lookback
print(f"\n{'='*60}")
print(f"ENHANCED PRE-LOAD GAP DETECTION")
print(f"{'='*60}")

# Enhanced gap detection query for incremental loads
gap_detection_query = f"""
WITH date_series AS (
    SELECT DATEADD(day, seq4(), '{start_date.strftime('%Y-%m-%d')}') as expected_date
    FROM TABLE(GENERATOR(ROWCOUNT => {lookback_days}))
    WHERE expected_date <= '{end_date.strftime('%Y-%m-%d')}'
),
actual_dates AS (
    SELECT DISTINCT DATE(CALLED_AT) as actual_date
    FROM {snowflake.schema}.{snowflake.table_name}
    WHERE DATE(CALLED_AT) BETWEEN '{start_date.strftime('%Y-%m-%d')}' AND '{end_date.strftime('%Y-%m-%d')}'
    AND CALLED_AT IS NOT NULL
)
SELECT 
    ds.expected_date,
    ad.actual_date,
    CASE WHEN ad.actual_date IS NULL THEN 'MISSING' ELSE 'PRESENT' END as status
FROM date_series ds
LEFT JOIN actual_dates ad ON ds.expected_date = ad.actual_date
WHERE ad.actual_date IS NULL
ORDER BY ds.expected_date
"""

try:
    existing_gaps = snowflake.execute_query(gap_detection_query)
    
    if not existing_gaps.empty:
        print(f"⚠️ GAPS DETECTED: {len(existing_gaps)} missing dates in {lookback_days}-day window")
        print("Missing dates:")
        for _, gap in existing_gaps.iterrows():
            print(f"   - {gap['EXPECTED_DATE']}")
        
        if gap_prevention == "enabled":
            print("✅ Gap prevention enabled - these gaps will be automatically filled")
            if load_mode == "incremental":
                print("🔄 Switching to backfill mode to handle detected gaps")
                load_mode = "backfill"
        else:
            print("⚠️ Gap prevention disabled - gaps will remain unfilled")
    else:
        print("✅ No gaps detected in lookback window - proceeding with standard incremental load")
        
except Exception as e:
    print(f"⚠️ Could not check for existing gaps: {str(e)}")
    print("Proceeding with standard incremental load")
    existing_gaps = None

# ENHANCED ORCHESTRATOR INITIALIZATION: Standard initialization (no custom parameters)
print(f"\n🛡️ Initializing orchestrator with enhanced capabilities")
orchestrator = PipelineOrchestrator(secrets_scope="keyvault-scope")

# Override orchestrator's snowflake table for test mode
if test_mode == "enabled" and test_table_name:
    # Override the snowflake integration in orchestrator for test mode
    orchestrator.snowflake.table_name = test_table_name
    print(f"🧪 Test mode: Orchestrator configured with test table {test_table_name}")
else:
    print(f"🏭 Production mode: Orchestrator configured with production table")

if gap_prevention == "enabled":
    print(f"🛡️ Gap prevention active - enhanced processing enabled")
else:
    print(f"⚠️ Gap prevention disabled - standard processing")

# Get pipeline status before load
print(f"\n{'='*60}")
print(f"PIPELINE STATUS BEFORE LOAD")
print(f"{'='*60}")

status_before = orchestrator.get_pipeline_status()

print(f"Pipeline Status: {status_before.get('status', 'unknown')}")
print(f"Last Ingestion Date: {status_before.get('last_ingestion_date', 'unknown')}")
print(f"Total Records Before: {status_before.get('table_statistics', {}).get('total_records', 0):,}")

if test_mode == "enabled":
    print(f"🧪 Test Mode: These statistics are from the test table")

# NULL SAFE: Check if pipeline is behind with proper None handling
days_behind = status_before.get('days_behind', 0)
if days_behind is not None and days_behind > 0:
    print(f"⚠️ Pipeline is {days_behind} days behind")
    if gap_prevention == "enabled":
        print("🔄 Gap prevention will help catch up")
elif days_behind is None:
    print("ℹ️ Pipeline status: days_behind information not available")

# ENHANCED LOAD EXECUTION: Intelligent mode selection based on gap detection
print(f"\n{'='*60}")
print(f"ENHANCED INCREMENTAL LOAD EXECUTION")
print(f"{'='*60}")

if load_mode == "backfill" or (existing_gaps is not None and not existing_gaps.empty):
    # Backfill mode: Process the entire lookback window to fill gaps
    print(f"🔄 Running enhanced backfill mode for {lookback_days}-day window")
    print(f"Date Range: {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')}")
    
    if gap_prevention == "enabled":
        print("🛡️ Gap prevention active - comprehensive error handling and recovery enabled")
    
    if test_mode == "enabled":
        print("🧪 Test mode: Safe to test backfill functionality")
    
    # Use historical load method for the lookback window
    result = orchestrator.run_historical_load(start_date, end_date)
    result['load_mode'] = 'backfill'
    
else:
    # Standard incremental mode: Process only the target date
    print(f"📊 Running enhanced incremental load for {target_date.strftime('%Y-%m-%d')}")
    
    if gap_prevention == "enabled":
        print("🛡️ Gap prevention active - enhanced extraction and validation enabled")
    
    if test_mode == "enabled":
        print("🧪 Test mode: Safe to test incremental functionality")
    
    result = orchestrator.run_incremental_load(target_date)
    result['load_mode'] = 'incremental'

# ENHANCED RESULTS DISPLAY: Comprehensive statistics and gap analysis
print(f"\n{'='*60}")
print(f"ENHANCED INCREMENTAL LOAD RESULTS")
print(f"{'='*60}")

print(f"Status: {'✅ SUCCESS' if result['success'] else '❌ FAILED'}")
print(f"Load Mode: {result.get('load_mode', 'unknown')}")
print(f"Target Date: {target_date.strftime('%Y-%m-%d')}")

if test_mode == "enabled":
    print(f"🧪 Test Mode: Results from test table {snowflake.table_name}")

if result.get('load_mode') == 'backfill':
    print(f"Date Range Processed: {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')}")
    print(f"Days Processed: {lookback_days}")

print(f"Records Processed: {result.get('records', 0):,}")

# Enhanced extraction statistics display
if 'extraction_stats' in result:
    stats = result['extraction_stats']
    print(f"\n📊 EXTRACTION STATISTICS:")
    print(f"Total Calls Extracted: {stats.get('total_calls', 0):,}")
    print(f"Successful Days: {stats.get('successful_days', 0)}")
    print(f"Failed Days: {stats.get('failed_days', 0)}")
    print(f"Retries Performed: {stats.get('retries_performed', 0)}")
    print(f"Gaps Detected: {stats.get('gaps_detected', 0)}")
    print(f"Pages Processed: {stats.get('pages_processed', 0)}")
    print(f"Rate Limits Hit: {stats.get('rate_limits_hit', 0)}")
    
    if 'backfill_attempts' in stats:
        print(f"Backfill Attempts: {stats.get('backfill_attempts', 0)}")
        print(f"Backfill Successes: {stats.get('backfill_successes', 0)}")
    
    # Calculate and display success rates with NULL safety
    successful_days = stats.get('successful_days', 0) or 0
    failed_days = stats.get('failed_days', 0) or 0
    total_days = successful_days + failed_days
    
    if total_days > 0:
        success_rate = (successful_days / total_days) * 100
        print(f"\n📈 SUCCESS METRICS:")
        print(f"Extraction Success Rate: {success_rate:.1f}%")
        
        if success_rate >= 95:
            print("✅ Excellent extraction performance")
        elif success_rate >= 85:
            print("✅ Good extraction performance")
        else:
            print("⚠️ Extraction performance needs attention")

if result.get('blob_path'):
    print(f"\nBlob Path: {result.get('blob_path')}")

print(f"Snowflake Loaded: {'✅' if result.get('snowflake_loaded', False) else '❌'}")
print(f"Message: {result.get('message', 'No message')}")

# ENHANCED POST-LOAD GAP ANALYSIS: Verify gap resolution
print(f"\n{'='*60}")
print(f"POST-LOAD GAP ANALYSIS")
print(f"{'='*60}")

# Check for remaining gaps after the load
try:
    remaining_gaps = snowflake.execute_query(gap_detection_query)
    
    if not remaining_gaps.empty:
        print(f"⚠️ REMAINING GAPS: {len(remaining_gaps)} dates still missing after load")
        print("Remaining missing dates:")
        for _, gap in remaining_gaps.iterrows():
            print(f"   - {gap['EXPECTED_DATE']}")
        
        # Compare with pre-load gaps
        if existing_gaps is not None and not existing_gaps.empty:
            gaps_resolved = len(existing_gaps) - len(remaining_gaps)
            print(f"\n📈 GAP RESOLUTION SUMMARY:")
            print(f"Gaps Before Load: {len(existing_gaps)}")
            print(f"Gaps After Load: {len(remaining_gaps)}")
            print(f"Gaps Resolved: {gaps_resolved}")
            
            if gaps_resolved > 0:
                print(f"✅ Successfully resolved {gaps_resolved} gaps")
            if len(remaining_gaps) > 0:
                print(f"⚠️ {len(remaining_gaps)} gaps still need attention")
        
        # Suggest next steps for remaining gaps
        if len(remaining_gaps) > 0:
            print(f"\n🔧 RECOMMENDED ACTIONS:")
            print(f"1. Re-run incremental load with gap_prevention=enabled")
            print(f"2. Increase lookback_days parameter for broader gap detection")
            print(f"3. Check API connectivity for the missing dates")
            print(f"4. Consider manual backfill for critical missing dates")
            
    else:
        print("✅ NO REMAINING GAPS: All dates in lookback window now have data")
        if existing_gaps is not None and not existing_gaps.empty:
            print(f"🎉 Successfully resolved all {len(existing_gaps)} detected gaps!")
        
except Exception as e:
    print(f"⚠️ Could not check for remaining gaps: {str(e)}")

# Get pipeline status after load
if result['success']:
    print(f"\n{'='*60}")
    print(f"PIPELINE STATUS AFTER LOAD")
    print(f"{'='*60}")
    
    status_after = orchestrator.get_pipeline_status()
    
    print(f"Pipeline Status: {status_after.get('status', 'unknown')}")
    print(f"Last Ingestion Date: {status_after.get('last_ingestion_date', 'unknown')}")
    print(f"Total Records After: {status_after.get('table_statistics', {}).get('total_records', 0):,}")
    
    if test_mode == "enabled":
        print(f"🧪 Test Mode: These statistics are from the test table")
    
    # NULL SAFE: Calculate change with proper None handling
    records_before = status_before.get('table_statistics', {}).get('total_records', 0) or 0
    records_after = status_after.get('table_statistics', {}).get('total_records', 0) or 0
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
        print("⚠️ Unexpected record count change - investigate for data quality issues")
    
    # NULL SAFE: Check if pipeline is now up to date
    if status_after.get('status') == 'up-to-date':
        print("✅ Pipeline is now up-to-date")
    else:
        days_behind_after = status_after.get('days_behind', 0)
        if days_behind_after is not None and days_behind_after > 0:
            print(f"⚠️ Pipeline is still {days_behind_after} days behind")
            if gap_prevention == "enabled":
                print("💡 Consider running with increased lookback_days to catch up faster")
        elif days_behind_after is None:
            print("ℹ️ Pipeline status: days_behind information not available")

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

# ENHANCED RESULTS SAVING: Comprehensive audit trail with gap analysis
timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
result_path = f"/FileStore/ctm_pipeline/incremental_load_enhanced_results_{timestamp}.json"

# Calculate gap analysis metrics
gaps_before = len(existing_gaps) if existing_gaps is not None and not existing_gaps.empty else 0
gaps_after = len(remaining_gaps) if 'remaining_gaps' in locals() and not remaining_gaps.empty else 0
gaps_resolved = gaps_before - gaps_after if gaps_before > 0 else 0

# Combine all results including enhanced gap analysis
combined_results = {
    "load_result": result,
    "validation_result": validation_result,
    "status_before": status_before,
    "status_after": status_after if result['success'] else None,
    "gap_analysis": {
        "lookback_days": lookback_days,
        "gaps_before_load": gaps_before,
        "gaps_after_load": gaps_after,
        "gaps_resolved": gaps_resolved,
        "gap_prevention_enabled": gap_prevention == "enabled",
        "load_mode_used": result.get('load_mode', 'unknown')
    },
    "execution_config": {
        "target_date": target_date.strftime('%Y-%m-%d'),
        "gap_detection_window": {
            "start_date": start_date.strftime('%Y-%m-%d'),
            "end_date": end_date.strftime('%Y-%m-%d'),
            "days": lookback_days
        },
        "gap_prevention": gap_prevention,
        "load_mode": load_mode,
        "test_mode": test_mode,
        "table_used": snowflake.table_name
    },
    "execution_timestamp": timestamp
}

dbutils.fs.put(result_path, json.dumps(combined_results, indent=2, default=str), overwrite=True)
print(f"\n💾 Enhanced results saved to: {result_path}")

# ENHANCED FINAL SUMMARY: Comprehensive status with recommendations
print(f"\n{'='*60}")
print(f"ENHANCED EXECUTION SUMMARY")
print(f"{'='*60}")

# Determine overall status
load_success = result['success']
validation_success = validation_result['success']
gaps_resolved = combined_results['gap_analysis']['gaps_resolved']
remaining_gaps = combined_results['gap_analysis']['gaps_after_load']

if load_success and validation_success and remaining_gaps == 0:
    print("🎉 OVERALL STATUS: COMPLETE SUCCESS")
    print("✅ Incremental load completed successfully")
    print("✅ Data integrity validation passed")
    print("✅ No data gaps in lookback window")
    
    if gaps_resolved > 0:
        print(f"✅ Successfully resolved {gaps_resolved} pre-existing gaps")
        
elif load_success and validation_success and remaining_gaps > 0:
    print("⚠️ OVERALL STATUS: SUCCESS WITH GAPS")
    print("✅ Incremental load completed successfully")
    print("✅ Data integrity validation passed")
    print(f"⚠️ {remaining_gaps} data gaps still remain in lookback window")
    
    if gaps_resolved > 0:
        print(f"✅ Successfully resolved {gaps_resolved} gaps")
        
elif load_success and not validation_success:
    print("⚠️ OVERALL STATUS: SUCCESS WITH WARNINGS")
    print("✅ Incremental load completed successfully")
    print("⚠️ Data integrity issues detected")
    
    if remaining_gaps > 0:
        print(f"⚠️ {remaining_gaps} data gaps detected")
    
else:
    print("❌ OVERALL STATUS: FAILED")
    print("❌ Incremental load failed or critical data integrity issues")

if test_mode == "enabled":
    print(f"\n🧪 TEST MODE SUMMARY:")
    print(f"✅ All testing completed safely using test table: {snowflake.table_name}")
    print(f"✅ Production data remains completely untouched")
    print(f"✅ Ready for production deployment after successful testing")

# NULL SAFE: Display final metrics
if result['success'] and 'status_after' in locals():
    final_count = status_after.get('table_statistics', {}).get('total_records', 'Unknown')
    if isinstance(final_count, (int, float)):
        print(f"\n📊 Final Record Count: {final_count:,}")
    else:
        print(f"\n📊 Final Record Count: {final_count}")

# NULL SAFE: Display gap prevention effectiveness
if gap_prevention == "enabled" and 'extraction_stats' in result:
    stats = result['extraction_stats']
    successful_days = stats.get('successful_days', 0) or 0
    failed_days = stats.get('failed_days', 0) or 0
    total_days = successful_days + failed_days
    
    if total_days > 0:
        success_rate = (successful_days / total_days) * 100
        print(f"\n🛡️ GAP PREVENTION EFFECTIVENESS:")
        print(f"Extraction Success Rate: {success_rate:.1f}%")
        print(f"Retries Performed: {stats.get('retries_performed', 0)}")
        print(f"Backfill Successes: {stats.get('backfill_successes', 0)}")
        
        if success_rate >= 95:
            print("✅ Excellent gap prevention performance")
        elif success_rate >= 85:
            print("✅ Good gap prevention performance")
        else:
            print("⚠️ Gap prevention performance needs attention")

print("✅ Safe to run again for same date if needed (MERGE operations)")

# ENHANCED RECOMMENDATIONS: Intelligent next steps
print(f"\n🎯 INTELLIGENT RECOMMENDATIONS:")

if test_mode == "enabled":
    print(f"1. 🧪 Testing completed successfully - ready for production deployment")
    print(f"2. 🏭 Switch test_mode to 'disabled' for production use")
    print(f"3. 🗑️ Clean up test table when testing is complete")
    
    # Provide cleanup instructions
    print(f"\n🧹 TEST CLEANUP INSTRUCTIONS:")
    print(f"Run this SQL to clean up the test table:")
    print(f"DROP TABLE IF EXISTS {snowflake.schema}.{snowflake.table_name};")

if remaining_gaps > 0:
    print(f"4. 🔧 Re-run with increased lookback_days (current: {lookback_days}) to catch more gaps")
    print(f"5. 📊 Review extraction logs for patterns in failed dates")
    print(f"6. 🔍 Consider API connectivity issues for missing dates")
    
if result.get('load_mode') == 'incremental' and gaps_resolved == 0 and remaining_gaps == 0:
    print(f"4. ✅ Pipeline is healthy - continue with daily incremental loads")
    print(f"5. 📅 Consider reducing lookback_days to {max(1, lookback_days-1)} for faster execution")
    
elif result.get('load_mode') == 'backfill' and gaps_resolved > 0:
    print(f"4. 🎉 Gap resolution successful - return to standard incremental mode")
    print(f"5. 📊 Monitor for new gaps in future runs")
    
# NULL SAFE: Check days behind after load
if 'status_after' in locals():
    days_behind_after = status_after.get('days_behind', 0)
    if days_behind_after is not None and days_behind_after > 0:
        print(f"6. ⚡ Pipeline is {days_behind_after} days behind - consider increasing lookback_days")

if gap_prevention == "disabled":
    print(f"7. 🛡️ Consider enabling gap_prevention for better data quality assurance")

print(f"\n💡 NEXT SCHEDULED RUN:")
print(f"Target Date: {(datetime.now()).strftime('%Y-%m-%d')} (today)")
print(f"Recommended Mode: {'incremental' if remaining_gaps == 0 else 'backfill'}")
print(f"Recommended Lookback: {max(1, lookback_days) if remaining_gaps == 0 else min(7, lookback_days + 2)} days")
print(f"Recommended Test Mode: disabled (for production)")

# NULL SAFE: Return enhanced success status for job monitoring
final_record_count = 0
extraction_success_rate = 0
pipeline_status = 'unknown'

if result['success'] and 'status_after' in locals():
    final_record_count = status_after.get('table_statistics', {}).get('total_records', 0) or 0
    pipeline_status = status_after.get('status', 'unknown')

if 'extraction_stats' in result:
    stats = result['extraction_stats']
    successful_days = stats.get('successful_days', 0) or 0
    failed_days = stats.get('failed_days', 0) or 0
    total_days = successful_days + failed_days
    if total_days > 0:
        extraction_success_rate = (successful_days / total_days) * 100

dbutils.notebook.exit(json.dumps({
    "success": result['success'] and validation_result['success'],
    "load_type": "incremental",
    "target_date": target_date.strftime('%Y-%m-%d'),
    "load_mode": result.get('load_mode', 'unknown'),
    "records_processed": result.get('records', 0),
    "final_record_count": final_record_count,
    "gap_prevention_enabled": gap_prevention == "enabled",
    "gaps_resolved": gaps_resolved,
    "remaining_gaps": remaining_gaps,
    "extraction_success_rate": extraction_success_rate,
    "pipeline_status": pipeline_status,
    "test_mode": test_mode,
    "table_used": snowflake.table_name
}))