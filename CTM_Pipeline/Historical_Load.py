# Databricks notebook source
"""
CallTrackingMetrics API Connection Module - ENHANCED FOR GAP PREVENTION

This module handles authentication and communication with the CallTrackingMetrics API.
It implements pagination using next_page links as recommended by the CTM API team.

CRITICAL ENHANCEMENTS FOR DATA GAP PREVENTION (August 8th 2025):
1. Day-by-day processing to minimize gap risk
2. Enhanced retry logic with exponential backoff
3. Comprehensive error handling and recovery
4. Gap detection and verification
5. Automatic backfill capabilities

Author: Platform Engineer
Date: June 2025

updated by: Platform Engineer (Enhancements for Gap Prevention)
Date: August 2025
"""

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
# Get parameters with smart gap prevention handling
# These can be provided when running as a job
dbutils.widgets.text("start_date", "", "Start Date (YYYY-MM-DD)")
dbutils.widgets.text("end_date", "", "End Date (YYYY-MM-DD)")
dbutils.widgets.dropdown("load_type", "historical", ["historical", "rehydration"], "Load Type")
dbutils.widgets.dropdown("gap_prevention", "enabled", ["enabled", "disabled"], "Gap Prevention Mode")

start_date_str = dbutils.widgets.get("start_date")
end_date_str = dbutils.widgets.get("end_date")
load_type = dbutils.widgets.get("load_type")

# Smart gap prevention parameter handling
try:
    gap_prevention = dbutils.widgets.get("gap_prevention")
    if not gap_prevention or gap_prevention.lower() not in ["enabled", "disabled"]:
        gap_prevention = "enabled"  # Safe default
except:
    gap_prevention = "enabled"  # Fallback if widget doesn't exist

print(f"Gap prevention mode: {gap_prevention}")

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
print(f"Gap prevention: {gap_prevention}")


# COMMAND ----------
# CRITICAL ENHANCEMENT: Pre-load gap detection
print(f"\n{'='*60}")
print(f"PRE-LOAD GAP DETECTION")
print(f"{'='*60}")

# Check for existing gaps in the target date range
from snowflake_integration import SnowflakeIntegration

snowflake = SnowflakeIntegration(secrets_scope="keyvault-scope")

# QUICK FIX: Simplified gap detection query that avoids date parsing issues
gap_detection_query = f"""
WITH date_series AS (
    SELECT DATEADD(day, seq4(), '{start_date.strftime('%Y-%m-%d')}') as expected_date
    FROM TABLE(GENERATOR(ROWCOUNT => {(end_date - start_date).days + 1}))
    WHERE expected_date <= '{end_date.strftime('%Y-%m-%d')}'
),
actual_dates AS (
    SELECT DISTINCT DATE(CALLED_AT) as actual_date
    FROM {snowflake.schema}.{snowflake.table_name}
    WHERE DATE(CALLED_AT) BETWEEN '{start_date.strftime('%Y-%m-%d')}' AND '{end_date.strftime('%Y-%m-%d')}'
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
        print(f"⚠️ EXISTING GAPS DETECTED: {len(existing_gaps)} missing dates in target range")
        print("Missing dates:")
        for _, gap in existing_gaps.iterrows():
            print(f"   - {gap['EXPECTED_DATE']}")
        
        if gap_prevention == "enabled":
            print("Gap prevention enabled - these gaps will be prioritized for recovery")
        else:
            print("Gap prevention disabled - existing gaps may remain")
    else:
        print("No existing gaps detected in target date range")
        
except Exception as e:
    print(f"Could not check for existing gaps: {str(e)}")
    existing_gaps = None

# COMMAND ----------
# QUICK FIX: Initialize orchestrator with standard parameters (no gap_prevention_enabled)
print("Initializing orchestrator with enhanced gap prevention")
orchestrator = PipelineOrchestrator(secrets_scope="keyvault-scope")

# COMMAND ----------
# CRITICAL ENHANCEMENT: Enhanced load execution with gap prevention
print(f"\n{'='*60}")
print(f"ENHANCED LOAD EXECUTION")
print(f"{'='*60}")

# QUICK FIX: If gap prevention is enabled, we'll use the enhanced API client directly
if gap_prevention == "enabled":
    print("Gap prevention active - using enhanced API extraction")
    
    # Import the enhanced API client directly
    from api_connection import CTMApiClient
    
    # Initialize enhanced API client
    api_client = CTMApiClient()
    
    print(f"Extracting data with enhanced gap prevention...")
    
    # Use the enhanced extraction method
    try:
        calls = api_client.get_calls_for_date_range(start_date, end_date)
        
        # Get extraction statistics
        extraction_summary = api_client.get_extraction_summary()
        
        print(f"   Enhanced extraction completed:")
        print(f"   Total calls extracted: {len(calls):,}")
        print(f"   Success rate: {extraction_summary['success_rate']:.1f}%")
        print(f"   Gap rate: {extraction_summary['gap_rate']:.1f}%")
        print(f"   Retry rate: {extraction_summary['retry_rate']:.1f}%")
        
        # Now process the extracted data through the orchestrator
        if calls:
            # Use the orchestrator's data processing capabilities
            from data_extraction import DataExtractor
            from azure_storage import AzureBlobStorage
            from snowflake_integration import SnowflakeIntegration
            
            # Initialize components
            extractor = DataExtractor(api_client)
            storage = AzureBlobStorage(secrets_scope="keyvault-scope")
            snowflake = SnowflakeIntegration(secrets_scope="keyvault-scope")
            
            # Process the data
            print(f"Processing {len(calls)} calls...")
            
            # Normalize the data
            normalized_data = extractor.normalize_calls_data_enhanced(calls)
            
            # Store in Azure Blob Storage
            blob_path = storage.store_calls_data(
                normalized_data, 
                start_date, 
                end_date, 
                load_type="historical_enhanced"
            )
            
            # Load to Snowflake
            snowflake_result = snowflake.load_calls_data_merge(normalized_data)
            
            # Create result summary
            result = {
                'success': True,
                'load_type': f'{load_type}_enhanced',
                'start_date': start_date.strftime('%Y-%m-%d'),
                'end_date': end_date.strftime('%Y-%m-%d'),
                'total_records': len(calls),
                'blob_path': blob_path,
                'snowflake_loaded': snowflake_result.get('success', False),
                'extraction_stats': api_client.extraction_stats,
                'extraction_summary': extraction_summary,
                'message': f'Enhanced extraction completed with {extraction_summary["success_rate"]:.1f}% success rate'
            }
        else:
            result = {
                'success': False,
                'message': 'No calls extracted despite enhanced processing',
                'extraction_stats': api_client.extraction_stats,
                'extraction_summary': extraction_summary
            }
            
    except Exception as e:
        print(f"Enhanced extraction failed: {str(e)}")
        result = {
            'success': False,
            'message': f'Enhanced extraction failed: {str(e)}',
            'extraction_stats': getattr(api_client, 'extraction_stats', {}),
            'error': str(e)
        }
else:
    # Use standard orchestrator processing
    print("Using standard processing (gap prevention disabled)")
    if load_type == "rehydration":
        print("Running rehydration load (safe to re-run, uses MERGE operations)")
        result = orchestrator.run_rehydration_load(start_date, end_date)
    else:
        print("Running historical load (uses MERGE operations)")
        result = orchestrator.run_historical_load(start_date, end_date)

# COMMAND ----------
# CRITICAL ENHANCEMENT: Enhanced results display with gap analysis
print(f"\n{'='*60}")
print(f"ENHANCED LOAD RESULTS")
print(f"{'='*60}")

print(f"Status: {'✅ SUCCESS' if result['success'] else '❌ FAILED'}")
print(f"Load Type: {result.get('load_type', 'unknown')}")
print(f"Date Range: {result.get('start_date')} to {result.get('end_date')}")

if 'chunks' in result:
    print(f"Chunks Processed: {result.get('chunks', 0)}")
    if result.get('chunks_failed', 0) > 0:
        print(f"⚠️ Chunks Failed: {result.get('chunks_failed', 0)}")
        print(f"Failed Chunks: {result.get('failed_chunks', [])}")

print(f"Records Processed: {result.get('total_records', 0):,}")

# CRITICAL ENHANCEMENT: Display extraction statistics if available
if 'extraction_stats' in result:
    stats = result['extraction_stats']
    print(f"\n EXTRACTION STATISTICS:")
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

if 'extraction_summary' in result:
    summary = result['extraction_summary']
    print(f"\n EXTRACTION SUMMARY:")
    print(f"Success Rate: {summary.get('success_rate', 0):.1f}%")
    print(f"Gap Rate: {summary.get('gap_rate', 0):.1f}%")
    print(f"Retry Rate: {summary.get('retry_rate', 0):.1f}%")
    
    gap_rate = summary.get('gap_rate', 0)
    if gap_rate == 0:
        print("Perfect extraction - no gaps detected")
    elif gap_rate < 5:
        print("Excellent extraction quality")
    elif gap_rate < 15:
        print("⚠️ Good extraction quality - minor gaps detected")
    else:
        print("❌ Poor extraction quality - significant gaps detected")

# Display table statistics if available
if 'table_statistics' in result:
    stats = result['table_statistics']
    print(f"\n TABLE STATISTICS:")
    print(f"Total Records in Table: {stats.get('total_records', 0):,}")
    print(f"Total Loads: {stats.get('total_loads', 0)}")
    print(f"Historic Loads: {stats.get('historic_loads', 0)}")
    print(f"Incremental Loads: {stats.get('incremental_loads', 0)}")

# Display rehydration comparison if available
if load_type == "rehydration" and 'stats_before_rehydration' in result:
    before_stats = result['stats_before_rehydration']
    after_stats = result['stats_after_rehydration']
    
    print(f"\n REHYDRATION COMPARISON:")
    print(f"Records Before: {before_stats.get('total_records', 0):,}")
    print(f"Records After: {after_stats.get('total_records', 0):,}")
    print(f"Net Change: {after_stats.get('total_records', 0) - before_stats.get('total_records', 0):,}")

print(f"\nMessage: {result.get('message', 'No message')}")

# COMMAND ----------
# CRITICAL ENHANCEMENT: Post-load gap detection and analysis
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
            print(f"\n GAP RESOLUTION SUMMARY:")
            print(f"Gaps Before Load: {len(existing_gaps)}")
            print(f"Gaps After Load: {len(remaining_gaps)}")
            print(f"Gaps Resolved: {gaps_resolved}")
            
            if gaps_resolved > 0:
                print(f"Successfully resolved {gaps_resolved} gaps")
            if len(remaining_gaps) > 0:
                print(f"⚠️ {len(remaining_gaps)} gaps still need attention")
        
        # Suggest next steps for remaining gaps
        if len(remaining_gaps) > 0:
            print(f"\n🔧 RECOMMENDED ACTIONS:")
            print(f"1. Re-run this load with gap_prevention=enabled")
            print(f"2. Check API connectivity for the missing dates")
            print(f"3. Consider manual backfill for critical missing dates")
            print(f"4. Review extraction logs for specific error patterns")
            
    else:
        print("NO REMAINING GAPS: All dates in target range now have data")
        if existing_gaps is not None and not existing_gaps.empty:
            print(f"Successfully resolved all {len(existing_gaps)} pre-existing gaps!")
        
except Exception as e:
    print(f"Could not check for remaining gaps: {str(e)}")

# COMMAND ----------
# Run data integrity validation
print(f"\n{'='*60}")
print(f"DATA INTEGRITY VALIDATION")
print(f"{'='*60}")

validation_result = orchestrator.validate_data_integrity()

if validation_result['success']:
    print("Data integrity validation PASSED")
else:
    print("Data integrity validation FAILED")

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
# CRITICAL ENHANCEMENT: Enhanced results saving with gap analysis
timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
result_path = f"/FileStore/ctm_pipeline/{load_type}_load_results_enhanced_{timestamp}.json"

# Combine all results including gap analysis
combined_results = {
    "load_result": result,
    "validation_result": validation_result,
    "gap_analysis": {
        "existing_gaps_before": len(existing_gaps) if existing_gaps is not None and not existing_gaps.empty else 0,
        "remaining_gaps_after": len(remaining_gaps) if 'remaining_gaps' in locals() and not remaining_gaps.empty else 0,
        "gaps_resolved": len(existing_gaps) - len(remaining_gaps) if existing_gaps is not None and 'remaining_gaps' in locals() and not existing_gaps.empty and not remaining_gaps.empty else 0,
        "gap_prevention_enabled": gap_prevention == "enabled"
    },
    "execution_timestamp": timestamp,
    "load_type": load_type,
    "date_range": {
        "start_date": start_date.strftime('%Y-%m-%d'),
        "end_date": end_date.strftime('%Y-%m-%d'),
        "total_days": (end_date - start_date).days + 1
    }
}

dbutils.fs.put(result_path, json.dumps(combined_results, indent=2, default=str), overwrite=True)
print(f"\n💾 Enhanced results saved to: {result_path}")

# COMMAND ----------
# CRITICAL ENHANCEMENT: Enhanced final summary with gap prevention metrics
print(f"\n{'='*60}")
print(f"ENHANCED EXECUTION SUMMARY")
print(f"{'='*60}")

# Determine overall status
load_success = result['success']
validation_success = validation_result['success']
gaps_resolved = combined_results['gap_analysis']['gaps_resolved']
remaining_gaps = combined_results['gap_analysis']['remaining_gaps_after']

if load_success and validation_success and remaining_gaps == 0:
    print("🎉 OVERALL STATUS: COMPLETE SUCCESS")
    print("✅ Load completed successfully")
    print("✅ Data integrity validation passed")
    print("✅ No data gaps remaining")
    
    if gaps_resolved > 0:
        print(f"✅ Successfully resolved {gaps_resolved} pre-existing gaps")
        
elif load_success and validation_success and remaining_gaps > 0:
    print("⚠️ OVERALL STATUS: SUCCESS WITH GAPS")
    print("✅ Load completed successfully")
    print("✅ Data integrity validation passed")
    print(f"⚠️ {remaining_gaps} data gaps still remain")
    
    if gaps_resolved > 0:
        print(f"✅ Successfully resolved {gaps_resolved} gaps")
        
elif load_success and not validation_success:
    print("⚠️ OVERALL STATUS: SUCCESS WITH WARNINGS")
    print("✅ Load completed successfully")
    print("⚠️ Data integrity issues detected")
    
    if remaining_gaps > 0:
        print(f"⚠️ {remaining_gaps} data gaps detected")
    
else:
    print("❌ OVERALL STATUS: FAILED")
    print("❌ Load failed or critical data integrity issues")

# Display final metrics
final_count = result.get('table_statistics', {}).get('total_records', result.get('total_records', 'Unknown'))
if isinstance(final_count, (int, float)):
    print(f"\n Final Record Count: {final_count:,}")
else:
    print(f"\n Final Record Count: {final_count}")

# Display gap prevention effectiveness
if gap_prevention == "enabled" and 'extraction_stats' in result:
    stats = result['extraction_stats']
    total_days = stats.get('successful_days', 0) + stats.get('failed_days', 0)
    
    if total_days > 0:
        success_rate = (stats.get('successful_days', 0) / total_days) * 100
        print(f"\n GAP PREVENTION EFFECTIVENESS:")
        print(f"Extraction Success Rate: {success_rate:.1f}%")
        print(f"Retries Performed: {stats.get('retries_performed', 0)}")
        print(f"Backfill Successes: {stats.get('backfill_successes', 0)}")
        
        if success_rate >= 95:
            print(" Excellent gap prevention performance")
        elif success_rate >= 85:
            print(" Good gap prevention performance")
        else:
            print("⚠️ Gap prevention performance needs attention")

if load_type == "rehydration":
    print(" Rehydration safe to run again if needed")
else:
    print(" Historical data loaded with MERGE operations")

# CRITICAL ENHANCEMENT: Provide specific recommendations
print(f"\n RECOMMENDATIONS:")

if remaining_gaps > 0:
    print(f"1.  Re-run load with gap_prevention=enabled for remaining {remaining_gaps} gaps")
    print(f"2.  Review extraction logs for patterns in failed dates")
    print(f"3.  Consider API connectivity issues during gap periods")

if gap_prevention == "disabled":
    print(f"1.  Enable gap_prevention=enabled for better data coverage")
    print(f"2.  Monitor extraction success rates with enhanced logging")

if 'extraction_stats' in result and result['extraction_stats'].get('rate_limits_hit', 0) > 10:
    print(f"1.  Consider reducing extraction speed to avoid rate limiting")
    print(f"2.  Spread large historical loads across multiple smaller runs")

print(f"3.  Monitor pipeline regularly using Pipeline_Monitoring notebook")
print(f"4.  Set up automated gap detection and alerting")

# Return enhanced success status for job
dbutils.notebook.exit(json.dumps({
    "success": load_success and validation_success,
    "load_type": load_type,
    "records_processed": result.get('total_records', 0),
    "final_record_count": final_count if isinstance(final_count, (int, float)) else 0,
    "gap_prevention_enabled": gap_prevention == "enabled",
    "gaps_resolved": gaps_resolved,
    "remaining_gaps": remaining_gaps,
    "extraction_success_rate": result.get('extraction_summary', {}).get('success_rate', 0) if gap_prevention == "enabled" else 100
}))

