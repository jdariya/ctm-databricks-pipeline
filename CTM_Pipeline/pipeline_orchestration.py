"""
Pipeline Orchestration Module - MERGE-Based Implementation

This module orchestrates the end-to-end CallTrackingMetrics data pipeline,
using MERGE operations for safe data loading and rehydration.

Author: Platform Engineer
Date: June 2025
Version: 2.0 - MERGE Implementation
"""

import logging
from datetime import datetime, timedelta
from typing import Dict, Any, Optional

# Import pipeline modules
from api_connection import CTMApiClient
from data_extraction import DataExtractor
from azure_storage import AzureBlobStorage
from snowflake_integration import SnowflakeIntegration

class PipelineOrchestrator:
    """
    Orchestrates the CallTrackingMetrics data pipeline with MERGE-based loading.
    """
    
    def __init__(self, secrets_scope: str = "keyvault-scope", dbutils=None):
        """
        Initialize the pipeline orchestrator.
        
        Args:
            secrets_scope: Databricks secrets scope name
            dbutils: Databricks utilities object (passed from notebook)
        """
        self.logger = logging.getLogger(__name__)
        self.secrets_scope = secrets_scope
        self.dbutils = dbutils
        
        # Initialize components
        self.api_client = CTMApiClient(secrets_scope=secrets_scope)
        self.data_extractor = DataExtractor(api_client=self.api_client, secrets_scope=secrets_scope)
        self.azure_storage = AzureBlobStorage(secrets_scope=secrets_scope, dbutils=dbutils)
        self.snowflake = SnowflakeIntegration(secrets_scope=secrets_scope, dbutils=dbutils)
        
        self.logger.info("Initialized CallTrackingMetrics pipeline orchestrator with MERGE-based loading")
    
    def run_daily_incremental_load(self, date: Optional[datetime] = None) -> Dict[str, Any]:
        """
        Run daily incremental load for a specific date using MERGE operations.
        
        Args:
            date: Date to load data for (defaults to yesterday)
            
        Returns:
            Dictionary with execution results
        """
        try:
            # Default to yesterday if no date provided
            if date is None:
                date = datetime.now() - timedelta(days=1)
            
            date_str = date.strftime('%Y-%m-%d')
            self.logger.info(f"Starting daily incremental load for {date_str}")
            
            # Step 1: Extract data for the date
            self.logger.info("Step 1: Extracting data from CallTrackingMetrics API")
            df = self.data_extractor.extract_yesterday_data()
            
            if df.empty:
                self.logger.warning(f"No data found for {date_str}")
                return {
                    "success": True,
                    "date": date_str,
                    "records": 0,
                    "message": f"No data found for {date_str}"
                }
            
            self.logger.info(f"Extracted {len(df)} records for {date_str}")
            
            # Step 2: Save to Azure Blob Storage
            self.logger.info("Step 2: Saving data to Azure Blob Storage")
            filename = f"ctm_calls_{date.strftime('%Y%m%d')}.parquet"
            blob_path = self.azure_storage.save_dataframe_to_blob(df, date, filename)
            self.logger.info(f"Saved data to blob: {blob_path}")
            
            # Step 3: Load to Snowflake using MERGE
            self.logger.info("Step 3: Loading data to Snowflake using MERGE operation")
            snowflake_success = self.snowflake.load_dataframe_to_snowflake(
                df=df,
                date=date,
                filename=filename,
                is_historic=False
            )
            
            if not snowflake_success:
                raise Exception("Failed to load data to Snowflake")
            
            self.logger.info(f"Successfully completed daily incremental load for {date_str}")
            
            return {
                "success": True,
                "date": date_str,
                "records": len(df),
                "blob_path": blob_path,
                "snowflake_loaded": snowflake_success,
                "load_type": "incremental_merge",
                "message": f"Successfully loaded {len(df)} records for {date_str} using MERGE"
            }
            
        except Exception as e:
            self.logger.error(f"Error in daily incremental load: {str(e)}")
            return {
                "success": False,
                "date": date.strftime('%Y-%m-%d') if date else "unknown",
                "error": str(e),
                "message": f"Failed to run daily incremental load: {str(e)}"
            }
    
    def run_incremental_load(self, date: datetime) -> Dict[str, Any]:
        """
        Run incremental load for a specific date.
        
        Args:
            date: Date to load data for
            
        Returns:
            Dictionary with execution results
        """
        return self.run_daily_incremental_load(date)
    
    def run_historical_load(self, start_date: datetime, end_date: datetime, chunk_size_days: int = 30) -> Dict[str, Any]:
        """
        Run historical load for a date range using MERGE operations.
        
        Args:
            start_date: Start date for historical load
            end_date: End date for historical load
            chunk_size_days: Number of days to process in each chunk
            
        Returns:
            Dictionary with execution results
        """
        try:
            self.logger.info(f"Starting historical load from {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')} using MERGE operations")
            
            # Ensure start date is not before 2023-01-01 (per CTM API team guidance)
            min_date = datetime(2023, 1, 1)
            if start_date < min_date:
                start_date = min_date
                self.logger.info(f"Adjusted start date to minimum allowed: {start_date.strftime('%Y-%m-%d')}")
            
            total_records = 0
            total_chunks = 0
            blob_paths = []
            failed_chunks = []
            
            # Process in chunks
            current_date = start_date
            while current_date <= end_date:
                chunk_end_date = min(current_date + timedelta(days=chunk_size_days - 1), end_date)
                
                self.logger.info(f"Processing chunk {total_chunks + 1}: {current_date.strftime('%Y-%m-%d')} to {chunk_end_date.strftime('%Y-%m-%d')}")
                
                try:
                    # Extract data for the chunk
                    df = self.data_extractor.extract_date_range_data(current_date, chunk_end_date)
                    
                    if not df.empty:
                        # Save to Azure Blob Storage
                        filename = f"ctm_calls_historical_{current_date.strftime('%Y%m%d')}_{chunk_end_date.strftime('%Y%m%d')}.parquet"
                        blob_path = self.azure_storage.save_dataframe_to_blob(df, current_date, filename)
                        blob_paths.append(blob_path)
                        
                        # Load to Snowflake using MERGE
                        snowflake_success = self.snowflake.load_dataframe_to_snowflake(
                            df=df,
                            date=current_date,
                            filename=filename,
                            is_historic=True
                        )
                        
                        if snowflake_success:
                            total_records += len(df)
                            self.logger.info(f"Successfully processed {len(df)} records for chunk {total_chunks + 1}")
                        else:
                            failed_chunks.append(f"{current_date.strftime('%Y-%m-%d')} to {chunk_end_date.strftime('%Y-%m-%d')}")
                            self.logger.warning(f"Failed to load chunk to Snowflake: {current_date.strftime('%Y-%m-%d')} to {chunk_end_date.strftime('%Y-%m-%d')}")
                    else:
                        self.logger.info(f"No data found for chunk: {current_date.strftime('%Y-%m-%d')} to {chunk_end_date.strftime('%Y-%m-%d')}")
                
                except Exception as chunk_error:
                    failed_chunks.append(f"{current_date.strftime('%Y-%m-%d')} to {chunk_end_date.strftime('%Y-%m-%d')}")
                    self.logger.error(f"Error processing chunk {current_date.strftime('%Y-%m-%d')} to {chunk_end_date.strftime('%Y-%m-%d')}: {str(chunk_error)}")
                
                total_chunks += 1
                current_date = chunk_end_date + timedelta(days=1)
            
            # Get final table statistics
            table_stats = self.snowflake.get_table_statistics()
            
            success = len(failed_chunks) == 0
            
            result = {
                "success": success,
                "start_date": start_date.strftime('%Y-%m-%d'),
                "end_date": end_date.strftime('%Y-%m-%d'),
                "chunks": total_chunks,
                "chunks_failed": len(failed_chunks),
                "failed_chunks": failed_chunks,
                "total_records": total_records,
                "blob_paths": blob_paths,
                "load_type": "historical_merge",
                "table_statistics": table_stats,
                "message": f"Historical load completed: {total_records} records processed across {total_chunks} chunks using MERGE operations"
            }
            
            if failed_chunks:
                result["message"] += f". {len(failed_chunks)} chunks failed."
            
            self.logger.info(result["message"])
            return result
            
        except Exception as e:
            self.logger.error(f"Error in historical load: {str(e)}")
            return {
                "success": False,
                "start_date": start_date.strftime('%Y-%m-%d') if start_date else "unknown",
                "end_date": end_date.strftime('%Y-%m-%d') if end_date else "unknown",
                "error": str(e),
                "message": f"Failed to run historical load: {str(e)}"
            }
    
    def run_rehydration_load(self, start_date: datetime, end_date: datetime, chunk_size_days: int = 30) -> Dict[str, Any]:
        """
        Run rehydration load to refresh existing data using MERGE operations.
        This is safe to run multiple times as it uses MERGE to handle duplicates.
        
        Args:
            start_date: Start date for rehydration
            end_date: End date for rehydration
            chunk_size_days: Number of days to process in each chunk
            
        Returns:
            Dictionary with execution results
        """
        try:
            self.logger.info(f"Starting rehydration load from {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')}")
            
            # Get table statistics before rehydration
            stats_before = self.snowflake.get_table_statistics()
            
            # Run the same process as historical load (MERGE handles duplicates)
            result = self.run_historical_load(start_date, end_date, chunk_size_days)
            
            # Update result to indicate this was a rehydration
            if result["success"]:
                result["load_type"] = "rehydration_merge"
                result["stats_before_rehydration"] = stats_before
                result["stats_after_rehydration"] = self.snowflake.get_table_statistics()
                result["message"] = f"Rehydration completed: {result['total_records']} records processed using MERGE operations"
            
            return result
            
        except Exception as e:
            self.logger.error(f"Error in rehydration load: {str(e)}")
            return {
                "success": False,
                "start_date": start_date.strftime('%Y-%m-%d') if start_date else "unknown",
                "end_date": end_date.strftime('%Y-%m-%d') if end_date else "unknown",
                "error": str(e),
                "message": f"Failed to run rehydration load: {str(e)}"
            }
    
    def get_pipeline_status(self) -> Dict[str, Any]:
        """
        Get the current status of the pipeline with enhanced statistics.
        
        Returns:
            Dictionary with pipeline status information
        """
        try:
            # Get latest ingestion date from Snowflake
            latest_date = self.snowflake.get_latest_ingestion_date()
            
            # Calculate days behind
            yesterday = datetime.now() - timedelta(days=1)
            yesterday = yesterday.replace(hour=0, minute=0, second=0, microsecond=0)
            
            if latest_date:
                # Normalize latest_date to datetime
                if isinstance(latest_date, str):
                    try:
                        latest_date = datetime.strptime(latest_date, '%Y-%m-%d')
                    except ValueError:
                        try:
                            latest_date = datetime.strptime(latest_date, '%Y-%m-%d %H:%M:%S')
                        except ValueError:
                            latest_date = datetime.now()
                elif isinstance(latest_date, datetime):
                    # already OK
                    pass
                elif hasattr(latest_date, 'year') and hasattr(latest_date, 'month') and hasattr(latest_date, 'day'):
                    # It is a date object, convert to datetime
                    latest_date = datetime.combine(latest_date, datetime.min.time())
                else:
                    # fallback
                    latest_date = datetime.now()

                # Now safe to subtract
                days_behind = (yesterday - latest_date).days
                yesterday_loaded = latest_date.date() >= yesterday.date()
            else:
                days_behind = None
                yesterday_loaded = False
                
            # Check yesterday's record count
            yesterday_count = self.snowflake.check_data_for_date(yesterday)
            
            # Get comprehensive table statistics
            table_stats = self.snowflake.get_table_statistics()
            
            return {
                "status": "up-to-date" if yesterday_loaded else "behind",
                "last_ingestion_date": latest_date.strftime('%Y-%m-%d') if latest_date else None,
                "yesterday_loaded": yesterday_loaded,
                "yesterday_record_count": yesterday_count,
                "days_behind": days_behind,
                "table_statistics": table_stats,
                "pipeline_type": "merge_based"
            }
            
        except Exception as e:
            self.logger.error(f"Error getting pipeline status: {str(e)}")
            return {
                "status": "error",
                "error": str(e),
                "pipeline_type": "merge_based"
            }
    
    def validate_data_integrity(self) -> Dict[str, Any]:
        """
        Validate data integrity and check for potential issues.
        
        Returns:
            Dictionary with validation results
        """
        try:
            self.logger.info("Running data integrity validation")
            
            validation_results = {
                "success": True,
                "checks": {},
                "warnings": [],
                "errors": []
            }
            
            # Check 1: Duplicate records (should be none with MERGE)
            try:
                # This assumes ID is the primary key
                duplicate_query = f"""
                SELECT COUNT(*) as duplicate_count
                FROM (
                    SELECT ID, COUNT(*) as cnt
                    FROM {self.snowflake.schema}.{self.snowflake.table_name}
                    GROUP BY ID
                    HAVING COUNT(*) > 1
                )
                """
                duplicate_result = self.snowflake.execute_query(duplicate_query)
                duplicate_count = int(duplicate_result['DUPLICATE_COUNT'].iloc[0])
                
                validation_results["checks"]["duplicate_records"] = {
                    "status": "pass" if duplicate_count == 0 else "fail",
                    "count": duplicate_count
                }
                
                if duplicate_count > 0:
                    validation_results["errors"].append(f"Found {duplicate_count} duplicate records")
                    validation_results["success"] = False
                    
            except Exception as e:
                validation_results["checks"]["duplicate_records"] = {
                    "status": "error",
                    "error": str(e)
                }
                validation_results["warnings"].append(f"Could not check for duplicates: {str(e)}")
            
            # Check 2: Data freshness
            try:
                latest_date = self.snowflake.get_latest_ingestion_date()
                if latest_date:
                    # Normalize latest_date to datetime
                    if isinstance(latest_date, str):
                        try:
                            latest_date = datetime.strptime(latest_date, '%Y-%m-%d')
                        except ValueError:
                            try:
                                latest_date = datetime.strptime(latest_date, '%Y-%m-%d %H:%M:%S')
                            except ValueError:
                                latest_date = datetime.now()
                    elif isinstance(latest_date, datetime):
                        # already OK
                        pass
                    elif hasattr(latest_date, 'year') and hasattr(latest_date, 'month') and hasattr(latest_date, 'day'):
                        # It is a date object, convert to datetime
                        latest_date = datetime.combine(latest_date, datetime.min.time())
                    else:
                        # fallback
                        latest_date = datetime.now()
                    
                    days_old = (datetime.now() - latest_date).days

                    validation_results["checks"]["data_freshness"] = {
                        "status": "pass" if days_old <= 2 else "warning",
                        "days_old": days_old,
                        "latest_date": latest_date.strftime('%Y-%m-%d')
                    }

                    if days_old > 2:
                        validation_results["warnings"].append(f"Data is {days_old} days old")
                else:
                    validation_results["checks"]["data_freshness"] = {
                        "status": "warning",
                        "message": "No ingestion date found"
                    }
                    validation_results["warnings"].append("No recent data ingestion found")
                    
            except Exception as e:
                validation_results["checks"]["data_freshness"] = {
                    "status": "error",
                    "error": str(e)
                }
                validation_results["warnings"].append(f"Could not check data freshness: {str(e)}")
            
            # Check 3: Table statistics
            try:
                table_stats = self.snowflake.get_table_statistics()
                validation_results["checks"]["table_statistics"] = {
                    "status": "pass",
                    "statistics": table_stats
                }
                
                if table_stats.get("total_records", 0) == 0:
                    validation_results["warnings"].append("Table appears to be empty")
                    
            except Exception as e:
                validation_results["checks"]["table_statistics"] = {
                    "status": "error",
                    "error": str(e)
                }
                validation_results["warnings"].append(f"Could not get table statistics: {str(e)}")
            
            return validation_results
            
        except Exception as e:
            self.logger.error(f"Error in data integrity validation: {str(e)}")
            return {
                "success": False,
                "error": str(e),
                "message": "Failed to run data integrity validation"
            }
    
    def cleanup(self):
        """
        Clean up resources.
        """
        try:
            if hasattr(self, 'snowflake'):
                self.snowflake.close_connection()
            self.logger.info("Pipeline orchestrator cleanup completed")
        except Exception as e:
            self.logger.error(f"Error during cleanup: {str(e)}")
    
    def __del__(self):
        """
        Destructor to ensure cleanup.
        """
        self.cleanup()