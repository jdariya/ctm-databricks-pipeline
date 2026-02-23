# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline Monitoring Notebook - ENHANCED WITH INCREMENTAL LOAD INTEGRATION
# MAGIC 
# MAGIC This notebook provides comprehensive monitoring of the CTM pipeline with enhanced gap detection capabilities and integration with the new Enhanced Incremental Load.
# MAGIC 
# MAGIC **CRITICAL ENHANCEMENTS (August 27th 2025):**
# MAGIC - Integration with Enhanced Incremental Load detailed logs
# MAGIC - Gap prevention effectiveness monitoring
# MAGIC - Self-healing pipeline performance analysis
# MAGIC - Enhanced extraction statistics from JSON logs
# MAGIC - Automated recommendations based on gap resolution patterns
# MAGIC - All existing monitoring capabilities preserved and enhanced

# COMMAND ----------
# Enhanced imports for comprehensive monitoring

import logging
import json
from datetime import datetime, timedelta
import pandas as pd
import glob
import os

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Import pipeline modules
from pipeline_orchestration import PipelineOrchestrator
from snowflake_integration import SnowflakeIntegration

print("🚀 Enhanced Pipeline Monitoring with Incremental Load Integration")
print("=" * 80)

# ENHANCED PARAMETER HANDLING: Smart defaults for monitoring
dbutils.widgets.text("date", "2025-08-27", "Target Date for Analysis (YYYY-MM-DD, leave empty for yesterday)")
dbutils.widgets.dropdown("notification_level", "summary", ["summary", "detailed"], "Notification Detail Level")
dbutils.widgets.text("analysis_days", "30", "Days to Analyze for Trends (default: 30)")

date_str = dbutils.widgets.get("date")
notification_level = dbutils.widgets.get("notification_level") or "summary"
analysis_days = int(dbutils.widgets.get("analysis_days") or "30")

# Date handling with smart defaults
if not date_str:
    target_date = datetime.now() - timedelta(days=1)  # Yesterday
    print(f"No date specified, analyzing yesterday: {target_date.strftime('%Y-%m-%d')}")
else:
    target_date = datetime.strptime(date_str, '%Y-%m-%d')
    print(f"Analyzing specified date: {target_date.strftime('%Y-%m-%d')}")

print(f"Analysis Period: Last {analysis_days} days")
print(f"Notification Level: {notification_level}")

# COMMAND ----------
# Initialize orchestrator and snowflake connections
print(f"\n{'='*60}")
print(f"INITIALIZING MONITORING SYSTEMS")
print(f"{'='*60}")

orchestrator = PipelineOrchestrator(secrets_scope="keyvault-scope")
snowflake = SnowflakeIntegration(secrets_scope="keyvault-scope")

print(f"✅ Pipeline orchestrator initialized")
print(f"✅ Snowflake connection established")
print(f"📊 Monitoring table: {snowflake.table_name}")

# COMMAND ----------
# NEW ENHANCEMENT: Enhanced Incremental Load Log Analysis
print(f"\n{'='*60}")
print(f"ENHANCED INCREMENTAL LOAD LOG ANALYSIS")
print(f"{'='*60}")

# Look for recent Enhanced Incremental Load result files
try:
    extraction_files = dbutils.fs.ls("/FileStore/ctm_pipeline/")
    
    incremental_files = []
    for file_info in extraction_files:
        if 'incremental_load_enhanced_results' in file_info.name and file_info.name.endswith('.json'):
            incremental_files.append(file_info)
    
    # Sort by modification time (most recent first)
    incremental_files.sort(key=lambda x: x.modificationTime, reverse=True)
    
    if incremental_files:
        print(f"📊 ENHANCED INCREMENTAL LOAD PERFORMANCE (Last 7 Runs):")
        
        total_gaps_resolved = 0
        total_runs_analyzed = 0
        successful_runs = 0
        gap_prevention_effectiveness = []
        
        # Analyze the most recent incremental load results
        for i, file_info in enumerate(incremental_files[:7]):
            try:
                file_content = dbutils.fs.head(file_info.path)
                incremental_data = json.loads(file_content)
                
                # Extract key metrics
                load_result = incremental_data.get('load_result', {})
                gap_analysis = incremental_data.get('gap_analysis', {})
                execution_config = incremental_data.get('execution_config', {})
                extraction_stats = load_result.get('extraction_stats', {})
                
                execution_date = execution_config.get('target_date', 'unknown')
                load_mode = gap_analysis.get('load_mode_used', 'unknown')
                gaps_resolved = gap_analysis.get('gaps_resolved', 0)
                remaining_gaps = gap_analysis.get('gaps_after_load', 0)
                records_processed = load_result.get('records', 0)
                
                # Calculate success metrics
                successful_days = extraction_stats.get('successful_days', 0) or 0
                failed_days = extraction_stats.get('failed_days', 0) or 0
                total_days = successful_days + failed_days
                success_rate = (successful_days / total_days * 100) if total_days > 0 else 0
                
                # Track overall statistics
                total_gaps_resolved += gaps_resolved
                total_runs_analyzed += 1
                if load_result.get('success', False):
                    successful_runs += 1
                
                if success_rate > 0:
                    gap_prevention_effectiveness.append(success_rate)
                
                # Display run summary
                status_icon = "✅" if load_result.get('success', False) else "❌"
                mode_icon = "🔄" if load_mode == 'backfill' else "📊"
                
                print(f"   {execution_date}: {status_icon} {mode_icon} {load_mode} | {records_processed:,} records | {gaps_resolved} gaps resolved | {success_rate:.1f}% success")
                
                if gaps_resolved > 0:
                    print(f"      🛡️ Gap Resolution: {gaps_resolved} gaps resolved, {remaining_gaps} remaining")
                
                if notification_level == "detailed" and extraction_stats:
                    print(f"      📈 Extraction: {extraction_stats.get('total_calls', 0):,} calls, {extraction_stats.get('retries_performed', 0)} retries, {extraction_stats.get('rate_limits_hit', 0)} rate limits")
                    
            except Exception as e:
                print(f"   ⚠️ Could not parse log file {file_info.name}: {str(e)}")
                continue
        
        # Summary statistics
        print(f"\n📈 ENHANCED INCREMENTAL LOAD SUMMARY:")
        print(f"Total Runs Analyzed: {total_runs_analyzed}")
        print(f"Successful Runs: {successful_runs} ({(successful_runs/total_runs_analyzed*100):.1f}%)")
        print(f"Total Gaps Resolved: {total_gaps_resolved}")
        
        if gap_prevention_effectiveness:
            avg_effectiveness = sum(gap_prevention_effectiveness) / len(gap_prevention_effectiveness)
            print(f"Average Gap Prevention Effectiveness: {avg_effectiveness:.1f}%")
            
            if avg_effectiveness >= 95:
                print("✅ Excellent gap prevention performance")
            elif avg_effectiveness >= 85:
                print("✅ Good gap prevention performance")
            else:
                print("⚠️ Gap prevention performance needs attention")
        
        # Check most recent run for immediate issues
        if incremental_files:
            try:
                latest_content = dbutils.fs.head(incremental_files[0].path)
                latest_data = json.loads(latest_content)
                latest_gaps = latest_data.get('gap_analysis', {}).get('gaps_after_load', 0)
                
                if latest_gaps > 0:
                    print(f"\n⚠️ IMMEDIATE ATTENTION NEEDED:")
                    print(f"Latest run has {latest_gaps} unresolved gaps")
                    print(f"Recommendation: Review gap resolution logs and consider manual intervention")
                
            except:
                pass
                
    else:
        print("ℹ️ No Enhanced Incremental Load result files found")
        print("💡 Enhanced logs will be available after first Enhanced Incremental Load run")
        
except Exception as e:
    print(f"⚠️ Could not analyze Enhanced Incremental Load logs: {str(e)}")

# COMMAND ----------
# ENHANCED: Comprehensive gap analysis with 30-day lookback
print(f"\n{'='*60}")
print(f"COMPREHENSIVE GAP ANALYSIS")
print(f"{'='*60}")

# Analyze gaps over the specified analysis period
end_date = datetime.now().date()
start_date = end_date - timedelta(days=analysis_days)

# Enhanced gap analysis query
gap_analysis_query = f"""
WITH date_series AS (
    SELECT DATEADD(day, seq4(), '{start_date}') as expected_date
    FROM TABLE(GENERATOR(ROWCOUNT => {analysis_days + 1}))
    WHERE expected_date <= '{end_date}'
),
actual_dates AS (
    SELECT 
        DATE(CALLED_AT) as actual_date,
        COUNT(*) as record_count,
        MIN(CALLED_AT) as earliest_call,
        MAX(CALLED_AT) as latest_call,
        COUNT(DISTINCT CALLER_NUMBER) as unique_callers,
        AVG(DURATION) as avg_duration
    FROM {snowflake.schema}.{snowflake.table_name}
    WHERE DATE(CALLED_AT) BETWEEN '{start_date}' AND '{end_date}'
    GROUP BY DATE(CALLED_AT)
)
SELECT 
    ds.expected_date,
    COALESCE(ad.actual_date, NULL) as actual_date,
    COALESCE(ad.record_count, 0) as record_count,
    ad.earliest_call,
    ad.latest_call,
    COALESCE(ad.unique_callers, 0) as unique_callers,
    COALESCE(ad.avg_duration, 0) as avg_duration,
    CASE 
        WHEN ad.actual_date IS NULL THEN 'MISSING'
        WHEN ad.record_count = 0 THEN 'EMPTY'
        WHEN ad.record_count < 10 THEN 'LOW_VOLUME'
        WHEN ad.record_count < 50 THEN 'MODERATE_VOLUME'
        ELSE 'NORMAL'
    END as status
FROM date_series ds
LEFT JOIN actual_dates ad ON ds.expected_date = ad.actual_date
ORDER BY ds.expected_date DESC
"""

try:
    gap_analysis = snowflake.execute_query(gap_analysis_query)
    
    if not gap_analysis.empty:
        # Count different statuses
        status_counts = gap_analysis['STATUS'].value_counts()
        
        print(f"📊 GAP ANALYSIS (Last {analysis_days} Days):")
        print(f"Total Days Analyzed: {len(gap_analysis)}")
        
        for status, count in status_counts.items():
            if status == 'MISSING':
                print(f"❌ Missing Days: {count}")
            elif status == 'EMPTY':
                print(f"⚠️ Empty Days: {count}")
            elif status == 'LOW_VOLUME':
                print(f"📉 Low Volume Days: {count}")
            elif status == 'MODERATE_VOLUME':
                print(f"📊 Moderate Volume Days: {count}")
            else:
                print(f"✅ Normal Days: {count}")
        
        # Show missing dates
        missing_dates = gap_analysis[gap_analysis['STATUS'] == 'MISSING']
        if not missing_dates.empty:
            print(f"\n❌ MISSING DATES:")
            for _, row in missing_dates.iterrows():
                print(f"   - {row['EXPECTED_DATE']}")
        
        # Show low volume dates
        low_volume_dates = gap_analysis[gap_analysis['STATUS'] == 'LOW_VOLUME']
        if not low_volume_dates.empty:
            print(f"\n📉 LOW VOLUME DATES (< 10 records):")
            for _, row in low_volume_dates.iterrows():
                print(f"   - {row['EXPECTED_DATE']}: {row['RECORD_COUNT']} records")
        
        # Enhanced gap metrics
        total_days = len(gap_analysis)
        problem_days = len(missing_dates) + len(low_volume_dates)
        gap_rate = (problem_days / total_days) * 100
        
        # Calculate recent vs historical gap rates
        recent_analysis = gap_analysis.head(7)  # Last 7 days
        recent_problem_days = len(recent_analysis[recent_analysis['STATUS'].isin(['MISSING', 'LOW_VOLUME'])])
        recent_gap_rate = (recent_problem_days / 7) * 100
        
        print(f"\n📈 ENHANCED GAP METRICS:")
        print(f"Overall Gap Rate ({analysis_days} days): {gap_rate:.1f}%")
        print(f"Recent Gap Rate (7 days): {recent_gap_rate:.1f}%")
        
        # Gap trend analysis
        if recent_gap_rate < gap_rate:
            print("📈 Gap trend: IMPROVING (recent gaps lower than historical)")
        elif recent_gap_rate > gap_rate:
            print("📉 Gap trend: WORSENING (recent gaps higher than historical)")
        else:
            print("➡️ Gap trend: STABLE")
        
        # Overall assessment
        if gap_rate == 0:
            print("✅ Perfect data coverage - no gaps detected")
        elif gap_rate < 5:
            print("✅ Excellent data coverage - minimal gaps")
        elif gap_rate < 15:
            print("⚠️ Good data coverage - some gaps need attention")
        else:
            print("❌ Poor data coverage - significant gaps detected")
            
    else:
        print("⚠️ No data found for gap analysis")
        
except Exception as e:
    print(f"❌ Error performing gap analysis: {str(e)}")
    gap_analysis = None

# COMMAND ----------
# ENHANCED: Pipeline status with detailed analysis
print(f"\n{'='*60}")
print(f"ENHANCED PIPELINE STATUS")
print(f"{'='*60}")

status = orchestrator.get_pipeline_status()

print(f"Pipeline Status: {status['status']}")
print(f"Last Ingestion Date: {status.get('last_ingestion_date', 'Unknown')}")
print(f"Yesterday Loaded: {status.get('yesterday_loaded', False)}")
print(f"Yesterday Record Count: {status.get('yesterday_record_count', 0):,}")

# NULL SAFE: Days behind handling
days_behind = status.get('days_behind', 0)
if days_behind is not None and days_behind > 0:
    print(f"Days Behind: {days_behind}")
    
    print(f"\n⚠️ PIPELINE BEHIND SCHEDULE:")
    print(f"Days Behind: {days_behind}")
    
    if days_behind == 1:
        print("   Recommendation: Run Enhanced Incremental_Load for yesterday")
        print("   Expected Resolution: Automatic with gap_prevention=enabled")
    elif days_behind <= 7:
        print("   Recommendation: Run Enhanced Incremental_Load with increased lookback_days")
        print(f"   Suggested Parameters: lookback_days={days_behind + 2}, gap_prevention=enabled")
    else:
        print("   Recommendation: Run Historical_Load for comprehensive backfill")
        print("   Expected Resolution: Manual intervention required")
elif days_behind is None:
    print("Days Behind: Information not available")
else:
    print("Days Behind: 0 (Up to date)")

# Enhanced status analysis
table_stats = status.get('table_statistics', {})
if table_stats:
    total_records = table_stats.get('total_records', 0)
    print(f"\n📊 TABLE STATISTICS:")
    print(f"Total Records: {total_records:,}")
    
    # Calculate daily average
    if gap_analysis is not None and not gap_analysis.empty:
        normal_days = gap_analysis[gap_analysis['STATUS'] == 'NORMAL']
        if not normal_days.empty:
            avg_daily_records = normal_days['RECORD_COUNT'].mean()
            print(f"Average Daily Records: {avg_daily_records:.0f}")
            
            # Estimate missing records from gaps
            missing_days_count = len(gap_analysis[gap_analysis['STATUS'] == 'MISSING'])
            estimated_missing_records = missing_days_count * avg_daily_records
            print(f"Estimated Missing Records: {estimated_missing_records:.0f} ({missing_days_count} missing days)")

# COMMAND ----------
# ENHANCED: Data quality analysis with trend detection
print(f"\n{'='*60}")
print(f"ENHANCED DATA QUALITY ANALYSIS")
print(f"{'='*60}")

# Check for null values in key fields with trend analysis
null_check_query = f"""
SELECT 
    DATE(CALLED_AT) as call_date,
    COUNT(*) as total_records,
    COUNT(CASE WHEN ID IS NULL THEN 1 END) as null_id,
    COUNT(CASE WHEN CALLED_AT IS NULL THEN 1 END) as null_called_at,
    COUNT(CASE WHEN CALLER_NUMBER IS NULL THEN 1 END) as null_caller_number,
    COUNT(CASE WHEN TRACKING_NUMBER IS NULL THEN 1 END) as null_tracking_number,
    COUNT(CASE WHEN DURATION IS NULL THEN 1 END) as null_duration,
    COUNT(CASE WHEN DURATION = 0 THEN 1 END) as zero_duration,
    COUNT(DISTINCT CALLER_NUMBER) as unique_callers,
    COUNT(DISTINCT TRACKING_NUMBER) as unique_tracking_numbers
FROM {snowflake.schema}.{snowflake.table_name}
WHERE DATE(CALLED_AT) >= '{(datetime.now() - timedelta(days=14)).strftime('%Y-%m-%d')}'
GROUP BY DATE(CALLED_AT)
ORDER BY call_date DESC
"""

try:
    quality_result = snowflake.execute_query(null_check_query)
    
    if not quality_result.empty:
        # Overall quality metrics
        total_records = quality_result['TOTAL_RECORDS'].sum()
        
        print(f"📊 DATA QUALITY (Last 14 Days):")
        print(f"Total Records Analyzed: {total_records:,}")
        
        quality_fields = [
            ('ID', 'NULL_ID'),
            ('CALLED_AT', 'NULL_CALLED_AT'),
            ('CALLER_NUMBER', 'NULL_CALLER_NUMBER'),
            ('TRACKING_NUMBER', 'NULL_TRACKING_NUMBER'),
            ('DURATION', 'NULL_DURATION')
        ]
        
        quality_issues = 0
        for field_name, null_column in quality_fields:
            null_count = quality_result[null_column].sum()
            null_percentage = (null_count / total_records * 100) if total_records > 0 else 0
            
            if null_percentage == 0:
                print(f"✅ {field_name}: No null values")
            elif null_percentage < 1:
                print(f"⚠️ {field_name}: {null_count:,} null values ({null_percentage:.2f}%)")
                quality_issues += 1
            else:
                print(f"❌ {field_name}: {null_count:,} null values ({null_percentage:.2f}%)")
                quality_issues += 1
        
        # Additional quality checks
        zero_duration_count = quality_result['ZERO_DURATION'].sum()
        zero_duration_percentage = (zero_duration_count / total_records * 100) if total_records > 0 else 0
        
        if zero_duration_percentage > 5:
            print(f"⚠️ ZERO DURATION: {zero_duration_count:,} calls ({zero_duration_percentage:.2f}%)")
            quality_issues += 1
        
        # Quality trend analysis
        if len(quality_result) >= 7:
            recent_quality = quality_result.head(3)  # Last 3 days
            historical_quality = quality_result.tail(7)  # Days 8-14
            
            recent_null_rate = (recent_quality['NULL_CALLER_NUMBER'].sum() / recent_quality['TOTAL_RECORDS'].sum() * 100) if recent_quality['TOTAL_RECORDS'].sum() > 0 else 0
            historical_null_rate = (historical_quality['NULL_CALLER_NUMBER'].sum() / historical_quality['TOTAL_RECORDS'].sum() * 100) if historical_quality['TOTAL_RECORDS'].sum() > 0 else 0
            
            print(f"\n📈 QUALITY TREND ANALYSIS:")
            print(f"Recent Null Rate (3 days): {recent_null_rate:.2f}%")
            print(f"Historical Null Rate (7 days): {historical_null_rate:.2f}%")
            
            if recent_null_rate < historical_null_rate:
                print("📈 Quality trend: IMPROVING")
            elif recent_null_rate > historical_null_rate:
                print("📉 Quality trend: DECLINING")
            else:
                print("➡️ Quality trend: STABLE")
        
        # Overall quality assessment
        if quality_issues == 0:
            print("\n✅ Excellent data quality - no issues detected")
        elif quality_issues <= 2:
            print(f"\n⚠️ Good data quality - {quality_issues} minor issues")
        else:
            print(f"\n❌ Poor data quality - {quality_issues} issues need attention")
            
except Exception as e:
    print(f"❌ Error checking data quality: {str(e)}")

# COMMAND ----------
# ENHANCED: Volume trend analysis with anomaly detection
print(f"\n{'='*60}")
print(f"ENHANCED VOLUME TREND ANALYSIS")
print(f"{'='*60}")

volume_trend_query = f"""
SELECT 
    DATE(CALLED_AT) as call_date,
    COUNT(*) as daily_count,
    AVG(DURATION) as avg_duration,
    COUNT(DISTINCT CALLER_NUMBER) as unique_callers,
    COUNT(DISTINCT TRACKING_NUMBER) as unique_tracking_numbers,
    MIN(CALLED_AT) as first_call,
    MAX(CALLED_AT) as last_call,
    COUNT(CASE WHEN DURATION > 0 THEN 1 END) as calls_with_duration,
    COUNT(CASE WHEN DURATION > 60 THEN 1 END) as calls_over_1min
FROM {snowflake.schema}.{snowflake.table_name}
WHERE DATE(CALLED_AT) >= '{(datetime.now() - timedelta(days=21)).strftime('%Y-%m-%d')}'
GROUP BY DATE(CALLED_AT)
ORDER BY call_date DESC
LIMIT 21
"""

try:
    volume_trend = snowflake.execute_query(volume_trend_query)
    
    if not volume_trend.empty:
        print(f"📈 ENHANCED VOLUME TRENDS (Last 21 Days):")
        
        # Calculate enhanced statistics
        avg_daily_volume = volume_trend['DAILY_COUNT'].mean()
        min_daily_volume = volume_trend['DAILY_COUNT'].min()
        max_daily_volume = volume_trend['DAILY_COUNT'].max()
        std_daily_volume = volume_trend['DAILY_COUNT'].std()
        
        print(f"Average Daily Volume: {avg_daily_volume:.0f} calls")
        print(f"Volume Range: {min_daily_volume} - {max_daily_volume} calls")
        print(f"Volume Std Deviation: {std_daily_volume:.0f}")
        
        # Anomaly detection thresholds
        lower_threshold = avg_daily_volume - (2 * std_daily_volume)
        upper_threshold = avg_daily_volume + (2 * std_daily_volume)
        
        print(f"Anomaly Thresholds: {lower_threshold:.0f} - {upper_threshold:.0f}")
        
        # Show recent days with anomaly detection
        print(f"\nRecent Daily Volumes (with anomaly detection):")
        anomalies_detected = 0
        
        for _, row in volume_trend.head(10).iterrows():
            date_str = str(row['CALL_DATE'])
            count = int(row['DAILY_COUNT'])
            unique_callers = int(row['UNIQUE_CALLERS'])
            avg_duration = float(row['AVG_DURATION']) if row['AVG_DURATION'] else 0
            
            # Anomaly detection
            if count < lower_threshold:
                flag = "🚨 ANOMALY LOW"
                anomalies_detected += 1
            elif count > upper_threshold:
                flag = "🚨 ANOMALY HIGH"
                anomalies_detected += 1
            elif count < avg_daily_volume * 0.7:
                flag = "📉 LOW"
            elif count > avg_daily_volume * 1.3:
                flag = "📈 HIGH"
            else:
                flag = "✅"
                
            print(f"   {date_str}: {count:,} calls, {unique_callers} unique callers, {avg_duration:.1f}s avg {flag}")
        
        # Volume trend analysis
        if len(volume_trend) >= 14:
            recent_avg = volume_trend.head(7)['DAILY_COUNT'].mean()
            historical_avg = volume_trend.tail(7)['DAILY_COUNT'].mean()
            
            print(f"\n📊 VOLUME TREND ANALYSIS:")
            print(f"Recent Average (7 days): {recent_avg:.0f} calls")
            print(f"Historical Average (7 days): {historical_avg:.0f} calls")
            
            trend_change = ((recent_avg - historical_avg) / historical_avg * 100) if historical_avg > 0 else 0
            
            if abs(trend_change) < 5:
                print(f"➡️ Volume trend: STABLE ({trend_change:+.1f}%)")
            elif trend_change > 0:
                print(f"📈 Volume trend: INCREASING ({trend_change:+.1f}%)")
            else:
                print(f"📉 Volume trend: DECREASING ({trend_change:+.1f}%)")
        
        # Critical alerts
        if anomalies_detected > 0:
            print(f"\n🚨 VOLUME ANOMALIES DETECTED: {anomalies_detected} days with unusual volume")
        
        # Check most recent day
        most_recent = volume_trend.iloc[0]
        recent_volume = int(most_recent['DAILY_COUNT'])
        
        if recent_volume < avg_daily_volume * 0.3:
            print(f"\n❌ CRITICAL VOLUME ALERT: Recent volume ({recent_volume}) is critically low")
        elif recent_volume == 0:
            print(f"\n❌ CRITICAL: No calls recorded for most recent date")
            
    else:
        print("⚠️ No volume data available for trend analysis")
        
except Exception as e:
    print(f"❌ Error analyzing volume trends: {str(e)}")

# COMMAND ----------
# ENHANCED: API client performance monitoring
print(f"\n{'='*60}")
print(f"ENHANCED API CLIENT PERFORMANCE CHECK")
print(f"{'='*60}")

# Test the enhanced API client if available
try:
    from api_connection import CTMApiClient
    
    print("🔧 Testing enhanced API client capabilities...")
    
    # Initialize API client
    api_client = CTMApiClient()
    
    # Check if enhanced features are available
    if hasattr(api_client, 'extraction_stats'):
        print("✅ Enhanced API client detected with gap prevention capabilities")
        
        # Get current extraction statistics
        current_stats = api_client.extraction_stats
        
        print(f"📊 CURRENT API CLIENT STATISTICS:")
        print(f"Total API Calls Made: {current_stats.get('total_api_calls', 0):,}")
        print(f"Successful Extractions: {current_stats.get('successful_extractions', 0):,}")
        print(f"Failed Extractions: {current_stats.get('failed_extractions', 0):,}")
        print(f"Total Retries: {current_stats.get('total_retries', 0):,}")
        print(f"Rate Limits Hit: {current_stats.get('rate_limits_hit', 0):,}")
        
        # Calculate API performance metrics
        total_extractions = current_stats.get('successful_extractions', 0) + current_stats.get('failed_extractions', 0)
        if total_extractions > 0:
            api_success_rate = (current_stats.get('successful_extractions', 0) / total_extractions) * 100
            print(f"API Success Rate: {api_success_rate:.1f}%")
            
            if api_success_rate >= 95:
                print("✅ Excellent API performance")
            elif api_success_rate >= 85:
                print("✅ Good API performance")
            else:
                print("⚠️ API performance needs attention")
        
        # Test basic connectivity
        print(f"\n🔗 Testing API connectivity...")
        try:
            # Test with a small date range (yesterday)
            yesterday = datetime.now() - timedelta(days=1)
            test_calls = api_client.get_calls_for_date_range(yesterday, yesterday)
            
            print(f"✅ API connectivity test successful")
            print(f"   Test extraction returned {len(test_calls)} calls for yesterday")
            
            # Get test extraction summary
            if hasattr(api_client, 'get_extraction_summary'):
                test_summary = api_client.get_extraction_summary()
                print(f"   Test success rate: {test_summary.get('success_rate', 0):.1f}%")
            
        except Exception as e:
            print(f"⚠️ API connectivity test failed: {str(e)}")
            
    else:
        print("⚠️ Standard API client detected - enhanced gap prevention not available")
        print("   Consider updating to the enhanced API client for better gap prevention")
        
except ImportError:
    print("⚠️ Could not import API client - check module availability")
except Exception as e:
    print(f"⚠️ Error testing API client: {str(e)}")

# COMMAND ----------
# NEW ENHANCEMENT: Gap Prevention Effectiveness Analysis
print(f"\n{'='*60}")
print(f"GAP PREVENTION EFFECTIVENESS ANALYSIS")
print(f"{'='*60}")

# Analyze gap prevention effectiveness over time
try:
    # Look for patterns in gap resolution
    if gap_analysis is not None and not gap_analysis.empty:
        # Analyze gap patterns by day of week
        gap_analysis['EXPECTED_DATE'] = pd.to_datetime(gap_analysis['EXPECTED_DATE'])
        gap_analysis['DAY_OF_WEEK'] = gap_analysis['EXPECTED_DATE'].dt.day_name()
        
        # Gap patterns by day of week
        day_gap_analysis = gap_analysis.groupby('DAY_OF_WEEK')['STATUS'].apply(lambda x: (x == 'MISSING').sum()).reset_index()
        day_gap_analysis.columns = ['DAY_OF_WEEK', 'MISSING_COUNT']
        
        print(f"📅 GAP PATTERNS BY DAY OF WEEK:")
        for _, row in day_gap_analysis.iterrows():
            day = row['DAY_OF_WEEK']
            missing = row['MISSING_COUNT']
            if missing > 0:
                print(f"   {day}: {missing} missing days")
            else:
                print(f"   {day}: ✅ No gaps")
        
        # Identify problematic days
        problematic_days = day_gap_analysis[day_gap_analysis['MISSING_COUNT'] > 0]
        if not problematic_days.empty:
            print(f"\n⚠️ PROBLEMATIC DAYS OF WEEK:")
            for _, row in problematic_days.iterrows():
                print(f"   {row['DAY_OF_WEEK']}: {row['MISSING_COUNT']} gaps detected")
            print(f"   Recommendation: Monitor these days more closely")
        
        # Recent gap resolution effectiveness
        recent_gaps = gap_analysis.head(14)  # Last 2 weeks
        recent_missing = len(recent_gaps[recent_gaps['STATUS'] == 'MISSING'])
        recent_gap_rate = (recent_missing / 14) * 100
        
        print(f"\n🛡️ RECENT GAP PREVENTION EFFECTIVENESS:")
        print(f"Recent Gap Rate (14 days): {recent_gap_rate:.1f}%")
        
        if recent_gap_rate == 0:
            print("✅ Perfect gap prevention - no recent gaps")
        elif recent_gap_rate < 5:
            print("✅ Excellent gap prevention")
        elif recent_gap_rate < 15:
            print("⚠️ Good gap prevention - some improvement needed")
        else:
            print("❌ Poor gap prevention - immediate attention required")
            
except Exception as e:
    print(f"⚠️ Could not analyze gap prevention effectiveness: {str(e)}")

# COMMAND ----------
# ENHANCED: Automated recommendations with priority levels
print(f"\n{'='*60}")
print(f"ENHANCED AUTOMATED RECOMMENDATIONS")
print(f"{'='*60}")

recommendations = []
critical_recommendations = []
maintenance_recommendations = []

# Gap-based recommendations
if gap_analysis is not None and not gap_analysis.empty:
    missing_count = len(gap_analysis[gap_analysis['STATUS'] == 'MISSING'])
    low_volume_count = len(gap_analysis[gap_analysis['STATUS'] == 'LOW_VOLUME'])
    
    if missing_count > 0:
        if missing_count > 5:
            critical_recommendations.append(f"🚨 CRITICAL: Run Enhanced Incremental_Load with lookback_days={missing_count + 2} for {missing_count} missing dates")
        else:
            recommendations.append(f"🔧 Run Enhanced Incremental_Load with gap_prevention=enabled for {missing_count} missing dates")
    
    if low_volume_count > 0:
        recommendations.append(f"🔍 Investigate {low_volume_count} low-volume dates for potential partial gaps")

# Status-based recommendations
if status.get('days_behind', 0) is not None and status.get('days_behind', 0) > 0:
    days_behind = status.get('days_behind', 0)
    if days_behind == 1:
        recommendations.append("⏰ Run Enhanced Incremental_Load for yesterday")
    elif days_behind <= 3:
        recommendations.append(f"📅 Run Enhanced Incremental_Load with lookback_days={days_behind + 1}")
    else:
        critical_recommendations.append(f"🚨 CRITICAL: Pipeline {days_behind} days behind - immediate attention required")

# Quality-based recommendations
if 'quality_issues' in locals() and quality_issues > 2:
    recommendations.append("🔍 Investigate data quality issues in recent extractions")

# Volume-based recommendations
if 'recent_volume' in locals() and 'avg_daily_volume' in locals():
    if recent_volume < avg_daily_volume * 0.3:
        critical_recommendations.append("🚨 CRITICAL: Investigate significant volume drop in recent extractions")

# API performance recommendations
if 'api_success_rate' in locals() and api_success_rate < 85:
    recommendations.append("🔧 API performance below optimal - check connectivity and rate limiting")

# Enhanced Incremental Load recommendations
if 'total_gaps_resolved' in locals() and 'total_runs_analyzed' in locals():
    if total_runs_analyzed > 0:
        gap_resolution_rate = (total_gaps_resolved / total_runs_analyzed) if total_runs_analyzed > 0 else 0
        if gap_resolution_rate < 1 and 'missing_count' in locals() and missing_count > 0:
            recommendations.append("🛡️ Consider increasing lookback_days parameter for better gap detection")

# Maintenance recommendations
maintenance_recommendations.append("📊 Review monitoring dashboard daily for trend analysis")
maintenance_recommendations.append("🔄 Verify Enhanced Incremental Load is scheduled and running daily")

if 'incremental_files' in locals() and len(incremental_files) == 0:
    maintenance_recommendations.append("⚠️ No Enhanced Incremental Load logs found - verify enhanced pipeline is deployed")

# Display recommendations by priority
if critical_recommendations:
    print(f"🚨 CRITICAL RECOMMENDATIONS (Immediate Action Required):")
    for i, rec in enumerate(critical_recommendations, 1):
        print(f"{i}. {rec}")

if recommendations:
    print(f"\n🎯 HIGH PRIORITY RECOMMENDATIONS:")
    for i, rec in enumerate(recommendations, 1):
        print(f"{i}. {rec}")

if maintenance_recommendations:
    print(f"\n🔧 MAINTENANCE RECOMMENDATIONS:")
    for i, rec in enumerate(maintenance_recommendations, 1):
        print(f"{i}. {rec}")

if not critical_recommendations and not recommendations:
    print("✅ No immediate recommendations - pipeline operating normally")

# COMMAND ----------
# NEW ENHANCEMENT: Executive Summary for Notifications
print(f"\n{'='*60}")
print(f"EXECUTIVE SUMMARY")
print(f"{'='*60}")

# Calculate overall pipeline health score
health_score = 100
health_factors = []

# Gap analysis impact
if gap_analysis is not None and not gap_analysis.empty:
    missing_count = len(gap_analysis[gap_analysis['STATUS'] == 'MISSING'])
    gap_rate = (missing_count / len(gap_analysis)) * 100
    
    if gap_rate > 0:
        gap_penalty = min(gap_rate * 2, 30)  # Max 30 point penalty
        health_score -= gap_penalty
        health_factors.append(f"Gap Rate: {gap_rate:.1f}% (-{gap_penalty:.0f} points)")

# Days behind impact
if status.get('days_behind', 0) is not None and status.get('days_behind', 0) > 0:
    days_behind = status.get('days_behind', 0)
    behind_penalty = min(days_behind * 10, 40)  # Max 40 point penalty
    health_score -= behind_penalty
    health_factors.append(f"Days Behind: {days_behind} (-{behind_penalty} points)")

# Quality issues impact
if 'quality_issues' in locals() and quality_issues > 0:
    quality_penalty = min(quality_issues * 5, 20)  # Max 20 point penalty
    health_score -= quality_penalty
    health_factors.append(f"Quality Issues: {quality_issues} (-{quality_penalty} points)")

# Volume anomalies impact
if 'anomalies_detected' in locals() and anomalies_detected > 0:
    anomaly_penalty = min(anomalies_detected * 3, 15)  # Max 15 point penalty
    health_score -= anomaly_penalty
    health_factors.append(f"Volume Anomalies: {anomalies_detected} (-{anomaly_penalty} points)")

# Ensure health score doesn't go below 0
health_score = max(health_score, 0)

# Health score interpretation
if health_score >= 90:
    health_status = "✅ EXCELLENT"
    health_color = "GREEN"
elif health_score >= 75:
    health_status = "✅ GOOD"
    health_color = "YELLOW"
elif health_score >= 60:
    health_status = "⚠️ FAIR"
    health_color = "ORANGE"
else:
    health_status = "❌ POOR"
    health_color = "RED"

print(f"🎯 PIPELINE HEALTH SCORE: {health_score}/100 ({health_status})")

if health_factors:
    print(f"\nHealth Score Factors:")
    for factor in health_factors:
        print(f"   - {factor}")

# Key metrics summary
print(f"\n📊 KEY METRICS SUMMARY:")
if gap_analysis is not None and not gap_analysis.empty:
    missing_count = len(gap_analysis[gap_analysis['STATUS'] == 'MISSING'])
    print(f"   Missing Days ({analysis_days}d): {missing_count}")

if status.get('days_behind', 0) is not None:
    print(f"   Days Behind: {status.get('days_behind', 0)}")

if 'total_records' in locals():
    print(f"   Total Records: {total_records:,}")

if 'avg_daily_volume' in locals():
    print(f"   Avg Daily Volume: {avg_daily_volume:.0f}")

# Action items summary
action_items = len(critical_recommendations) + len(recommendations)
print(f"   Action Items: {action_items}")

# Final recommendation
print(f"\n💡 OVERALL RECOMMENDATION:")
if health_score >= 90:
    print("   Continue current monitoring schedule. Pipeline operating excellently.")
elif health_score >= 75:
    print("   Address minor issues during next maintenance window.")
elif health_score >= 60:
    print("   Schedule maintenance to address identified issues within 24 hours.")
else:
    print("   IMMEDIATE ACTION REQUIRED - Pipeline needs urgent attention.")

# COMMAND ----------
# Enhanced results saving with comprehensive audit trail
timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
result_path = f"/FileStore/ctm_pipeline/monitoring_results_{timestamp}.json"

# Compile comprehensive monitoring results
monitoring_results = {
    "monitoring_timestamp": timestamp,
    "target_date": target_date.strftime('%Y-%m-%d'),
    "analysis_period_days": analysis_days,
    "notification_level": notification_level,
    "pipeline_health": {
        "health_score": health_score,
        "health_status": health_status,
        "health_factors": health_factors
    },
    "pipeline_status": status,
    "gap_analysis_summary": {
        "total_days_analyzed": len(gap_analysis) if gap_analysis is not None else 0,
        "missing_days": len(gap_analysis[gap_analysis['STATUS'] == 'MISSING']) if gap_analysis is not None and not gap_analysis.empty else 0,
        "low_volume_days": len(gap_analysis[gap_analysis['STATUS'] == 'LOW_VOLUME']) if gap_analysis is not None and not gap_analysis.empty else 0,
        "gap_rate": (len(gap_analysis[gap_analysis['STATUS'] == 'MISSING']) / len(gap_analysis) * 100) if gap_analysis is not None and not gap_analysis.empty else 0
    },
    "quality_metrics": {
        "quality_issues_detected": quality_issues if 'quality_issues' in locals() else 0,
        "total_records_analyzed": total_records if 'total_records' in locals() else 0
    },
    "volume_metrics": {
        "avg_daily_volume": avg_daily_volume if 'avg_daily_volume' in locals() else 0,
        "volume_anomalies": anomalies_detected if 'anomalies_detected' in locals() else 0
    },
    "enhanced_incremental_load": {
        "total_runs_analyzed": total_runs_analyzed if 'total_runs_analyzed' in locals() else 0,
        "successful_runs": successful_runs if 'successful_runs' in locals() else 0,
        "total_gaps_resolved": total_gaps_resolved if 'total_gaps_resolved' in locals() else 0,
        "avg_gap_prevention_effectiveness": sum(gap_prevention_effectiveness) / len(gap_prevention_effectiveness) if 'gap_prevention_effectiveness' in locals() and gap_prevention_effectiveness else 0
    },
    "recommendations": {
        "critical": critical_recommendations,
        "high_priority": recommendations,
        "maintenance": maintenance_recommendations,
        "total_action_items": len(critical_recommendations) + len(recommendations)
    }
}

dbutils.fs.put(result_path, json.dumps(monitoring_results, indent=2, default=str), overwrite=True)
print(f"\n💾 Enhanced monitoring results saved to: {result_path}")

# Return monitoring summary for job monitoring
dbutils.notebook.exit(json.dumps({
    "success": True,
    "monitoring_timestamp": timestamp,
    "health_score": health_score,
    "health_status": health_status,
    "missing_days": len(gap_analysis[gap_analysis['STATUS'] == 'MISSING']) if gap_analysis is not None and not gap_analysis.empty else 0,
    "days_behind": status.get('days_behind', 0),
    "critical_recommendations": len(critical_recommendations),
    "total_recommendations": len(critical_recommendations) + len(recommendations),
    "pipeline_status": status.get('status', 'unknown')
}))
