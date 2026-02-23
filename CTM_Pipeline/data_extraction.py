"""
Data Extraction Module for CallTrackingMetrics to Snowflake Pipeline

This module handles the extraction and normalization of call activity data
from the CallTrackingMetrics API, implementing pagination and date-based filtering.

CRITICAL FIXES APPLIED (August 8th 2025):
1. Enhanced normalize_calls_data() to properly flatten nested objects and arrays
2. Added comprehensive field extraction for all missing API data
3. Improved error handling and data validation

Author: Platform Engineer
Date: June 2025

updated by: Platform Engineer (Enhancements for missing columns from bad nesting )
Date: August 2025
"""

import logging
import pandas as pd
import json
from datetime import datetime, timedelta
from typing import List, Dict, Optional, Tuple
from api_connection import CTMApiClient


class DataExtractor:
    """
    Handles data extraction and normalization from CallTrackingMetrics API.
    Enhanced version with comprehensive field extraction.
    """
    
    def __init__(self, api_client: CTMApiClient, secrets_scope: str = "ctm-keyvault-scope"):
        """
        Initialize the DataExtractor.
        
        Args:
            api_client: CTMApiClient instance for API communication
            secrets_scope: Databricks secrets scope name
        """
        self.api_client = api_client
        self.secrets_scope = secrets_scope
        self.logger = logging.getLogger(__name__)
        
    def extract_yesterday_data(self) -> pd.DataFrame:
        """
        Extract data for yesterday using the 'yesterday' time_duration filter.
        
        Returns:
            Normalized pandas DataFrame
        """
        self.logger.info("Extracting data for yesterday using time_duration filter")
        
        # Use the API client to get calls for yesterday
        calls = self.api_client.get_calls_for_yesterday()
        
        # Normalize the calls data with enhanced flattening
        return self.normalize_calls_data_enhanced(calls)
    
    def extract_date_range_data(self, start_date: datetime, end_date: datetime, 
                               chunk_size_days: int = 30) -> pd.DataFrame:
        """
        Extract data for a date range, processing in chunks to handle large datasets.
        
        Args:
            start_date: Start date for data extraction
            end_date: End date for data extraction
            chunk_size_days: Number of days to process in each chunk
            
        Returns:
            Normalized pandas DataFrame containing all extracted data
        """
        self.logger.info(f"Extracting data from {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')}")
        
        all_calls = []
        current_date = start_date
        
        while current_date <= end_date:
            # Calculate chunk end date
            chunk_end = min(current_date + timedelta(days=chunk_size_days - 1), end_date)
            
            self.logger.info(f"Processing chunk: {current_date.strftime('%Y-%m-%d')} to {chunk_end.strftime('%Y-%m-%d')}")
            
            try:
                # Extract data for this chunk
                chunk_calls = self.api_client.get_calls_for_date_range(
                    start_date=current_date,
                    end_date=chunk_end
                )
                
                if chunk_calls:
                    all_calls.extend(chunk_calls)
                    self.logger.info(f"Retrieved {len(chunk_calls)} calls for chunk")
                else:
                    self.logger.info("No calls found for this chunk")
                    
            except Exception as e:
                self.logger.error(f"Error extracting data for chunk {current_date.strftime('%Y-%m-%d')} to {chunk_end.strftime('%Y-%m-%d')}: {str(e)}")
                # Continue with next chunk instead of failing completely
                
            # Move to next chunk
            current_date = chunk_end + timedelta(days=1)
        
        self.logger.info(f"Total calls extracted: {len(all_calls)}")
        
        # Normalize all the calls data with enhanced flattening
        return self.normalize_calls_data_enhanced(all_calls)
    
    def extract_single_date_data(self, date: datetime) -> pd.DataFrame:
        """
        Extract data for a single date.
        
        Args:
            date: Date to extract data for
            
        Returns:
            Normalized pandas DataFrame
        """
        self.logger.info(f"Extracting data for single date: {date.strftime('%Y-%m-%d')}")
        
        # Use the API client to get calls for the specific date
        calls = self.api_client.get_calls_for_date_range(
            start_date=date,
            end_date=date
        )
        
        # Normalize the calls data with enhanced flattening
        return self.normalize_calls_data_enhanced(calls)
    
    def flatten_call_record(self, call_record: Dict) -> Dict:
        """
        CRITICAL FIX: Enhanced flattening logic that captures ALL API fields
        
        This is the key fix for the missing columns issue. Your original code
        was only doing basic DataFrame conversion without extracting nested data.
        
        Args:
            call_record: Single call record from API
            
        Returns:
            Flattened dictionary with all nested data extracted
        """
        flattened = {}
        
        # Basic fields (these should already be working in your current pipeline)
        basic_fields = [
            'id', 'sid', 'account_id', 'name', 'cnam', 'search', 'referrer', 
            'location', 'source', 'source_id', 'source_sid', 'tgid', 'likelihood',
            'duration', 'direction', 'talk_time', 'ring_time', 'hold_time', 
            'wait_time', 'parent_id', 'email', 'street', 'city', 'state', 
            'country', 'postal_code', 'called_at', 'unix_time', 'tracking_number_id',
            'tracking_number_sid', 'tracking_number', 'tracking_label', 
            'dial_status', 'is_new_caller', 'indexed_at', 'contact_number',
            'excluded', 'redacted', 'tracking_number_format', 'caller_number_format',
            'alternative_number', 'caller_number_complete', 'caller_number_bare',
            'tracking_number_bare', 'caller_number', 'visitor', 'left_talk_time',
            'right_talk_time', 'call_status', 'status', 'audio', 'day', 'month',
            'hour', 'notes', 'latitude', 'longitude', 'extended_lookup_on'
        ]
        
        for field in basic_fields:
            flattened[field] = call_record.get(field)
        
        # CRITICAL FIX 1: Financial data (currently missing - high business impact)
        flattened['billed_amount'] = call_record.get('billed_amount')
        flattened['billed_at'] = call_record.get('billed_at')
        
        # CRITICAL FIX 2: Agent data from nested object (currently missing)
        agent_data = call_record.get('agent', {})
        flattened['agent_id'] = call_record.get('agent_id')  # Top-level agent_id
        
        if agent_data and isinstance(agent_data, dict):
            flattened['agent_name'] = agent_data.get('name')
            flattened['agent_email'] = agent_data.get('email')
            flattened['agent_id_nested'] = agent_data.get('id')
        else:
            flattened['agent_name'] = None
            flattened['agent_email'] = None
            flattened['agent_id_nested'] = None
        
        # CRITICAL FIX 3: Phone number components from array (currently missing)
        caller_split = call_record.get('caller_number_split', [])
        flattened['caller_number_split_json'] = json.dumps(caller_split) if caller_split else None
        
        # Extract individual components for easier querying and analysis
        if caller_split and isinstance(caller_split, list) and len(caller_split) >= 4:
            flattened['caller_country_code'] = caller_split[0]
            flattened['caller_area_code'] = caller_split[1]
            flattened['caller_exchange'] = caller_split[2]
            flattened['caller_number_suffix'] = caller_split[3]
        else:
            flattened['caller_country_code'] = None
            flattened['caller_area_code'] = None
            flattened['caller_exchange'] = None
            flattened['caller_number_suffix'] = None
        
        # CRITICAL FIX 4: Rate center data from nested object (currently missing)
        rate_center = call_record.get('inbound_rate_center', {})
        if rate_center and isinstance(rate_center, dict):
            flattened['rate_center_country'] = rate_center.get('country')
            flattened['rate_center_prefix'] = rate_center.get('prefix')
            flattened['rate_center_tollfree'] = rate_center.get('tollfree')
        else:
            flattened['rate_center_country'] = None
            flattened['rate_center_prefix'] = None
            flattened['rate_center_tollfree'] = None
        
        # CRITICAL FIX 5: Google Analytics data from nested object (currently missing)
        ga_data = call_record.get('ga', {})
        if ga_data and isinstance(ga_data, dict):
            flattened['ga_cid'] = ga_data.get('cid')
        else:
            flattened['ga_cid'] = None
        
        # CRITICAL FIX 6: Call path data from array of objects (currently missing)
        call_path = call_record.get('call_path', [])
        flattened['call_path_json'] = json.dumps(call_path) if call_path else None
        
        # Extract primary route information for easier querying
        if call_path and isinstance(call_path, list) and len(call_path) > 0:
            first_route = call_path[0]
            if isinstance(first_route, dict):
                flattened['primary_route_name'] = first_route.get('route_name')
                flattened['primary_route_id'] = first_route.get('route_id')
                flattened['primary_route_type'] = first_route.get('route_type')
                flattened['primary_route_started_at'] = first_route.get('started_at')
            flattened['call_path_count'] = len(call_path)
        else:
            flattened['primary_route_name'] = None
            flattened['primary_route_id'] = None
            flattened['primary_route_type'] = None
            flattened['primary_route_started_at'] = None
            flattened['call_path_count'] = 0
        
        # CRITICAL FIX 7: Call legs data from array of objects (currently missing)
        legs = call_record.get('legs', [])
        flattened['legs_json'] = json.dumps(legs) if legs else None
        
        # Extract primary leg information for carrier and quality analysis
        if legs and isinstance(legs, list) and len(legs) > 0:
            primary_leg = legs[0]
            if isinstance(primary_leg, dict):
                flattened['primary_leg_started_at'] = primary_leg.get('started_at')
                flattened['primary_leg_end_at'] = primary_leg.get('end_at')
                flattened['primary_leg_sid'] = primary_leg.get('sid')
                flattened['primary_leg_to'] = primary_leg.get('to')
                flattened['primary_leg_from'] = primary_leg.get('from')
                flattened['primary_leg_status'] = primary_leg.get('status')
                flattened['primary_leg_tags'] = primary_leg.get('tags')
                flattened['primary_leg_pdd_ms'] = primary_leg.get('pdd_ms')
                flattened['primary_leg_direction'] = primary_leg.get('direction')
                flattened['primary_leg_disconnected_by'] = primary_leg.get('disconnected_by')
                flattened['primary_leg_from_carrier'] = primary_leg.get('from_carrier')
                flattened['primary_leg_from_connection'] = primary_leg.get('from_connection')
                flattened['primary_leg_to_carrier'] = primary_leg.get('to_carrier')
                flattened['primary_leg_to_connection'] = primary_leg.get('to_connection')
                flattened['primary_leg_duration'] = primary_leg.get('duration')
                flattened['primary_leg_connect_duration'] = primary_leg.get('connect_duration')
            flattened['legs_count'] = len(legs)
        else:
            # Set all leg fields to None if no legs data
            leg_fields = [
                'primary_leg_started_at', 'primary_leg_end_at', 'primary_leg_sid',
                'primary_leg_to', 'primary_leg_from', 'primary_leg_status',
                'primary_leg_tags', 'primary_leg_pdd_ms', 'primary_leg_direction',
                'primary_leg_disconnected_by', 'primary_leg_from_carrier',
                'primary_leg_from_connection', 'primary_leg_to_carrier',
                'primary_leg_to_connection', 'primary_leg_duration',
                'primary_leg_connect_duration'
            ]
            for field in leg_fields:
                flattened[field] = None
            flattened['legs_count'] = 0
        
        # Additional array fields as JSON for advanced analysis
        flattened['transfers_json'] = json.dumps(call_record.get('transfers', []))
        flattened['spotted_json'] = json.dumps(call_record.get('spotted', []))
        flattened['salesforce_json'] = json.dumps(call_record.get('salesforce', {}))
        flattened['callbacks_json'] = json.dumps(call_record.get('callbacks', []))
        flattened['emails_json'] = json.dumps(call_record.get('emails', []))
        flattened['tag_list_json'] = json.dumps(call_record.get('tag_list', []))
        
        # Add processing metadata for monitoring and debugging
        flattened['data_extraction_timestamp'] = datetime.utcnow().isoformat()
        flattened['api_version'] = 'v1'
        flattened['extraction_method'] = 'enhanced_flattening_v2'
        
        return flattened
    
    def normalize_calls_data_enhanced(self, calls: List[Dict]) -> pd.DataFrame:
        """
        CRITICAL FIX: Enhanced normalization that properly flattens all nested data
        
        This replaces your original normalize_calls_data() function and is the
        key fix for the missing columns issue.
        
        Args:
            calls: List of call dictionaries from the API
            
        Returns:
            Normalized pandas DataFrame with all nested data flattened
        """
        if not calls:
            self.logger.warning("No calls to normalize")
            return pd.DataFrame()
            
        self.logger.info(f"Normalizing {len(calls)} calls with enhanced flattening")
        
        try:
            # CRITICAL CHANGE: Instead of just converting to DataFrame,
            # we now flatten each call record to extract nested data
            flattened_calls = []
            
            for i, call_record in enumerate(calls):
                try:
                    flattened_call = self.flatten_call_record(call_record)
                    flattened_calls.append(flattened_call)
                except Exception as e:
                    self.logger.error(f"Error flattening call record {i}: {str(e)}")
                    # Continue with other records instead of failing completely
                    continue
            
            if not flattened_calls:
                self.logger.error("No calls could be flattened successfully")
                return pd.DataFrame()
            
            # Convert flattened data to DataFrame
            df = pd.DataFrame(flattened_calls)
            
            # Add called_at_date for date-based operations (using called_at as anchor field)
            if 'called_at' in df.columns:
                df['called_at_dt'] = pd.to_datetime(df['called_at'])
                df['called_at_date'] = df['called_at_dt'].dt.strftime('%Y-%m-%d')
            
            # Convert most values to strings to prevent Snowflake ingestion issues
            # but preserve numeric fields for proper data types
            numeric_fields = [
                'billed_amount', 'duration', 'talk_time', 'ring_time', 'hold_time',
                'wait_time', 'unix_time', 'left_talk_time', 'right_talk_time',
                'latitude', 'longitude', 'call_path_count', 'legs_count',
                'primary_leg_pdd_ms', 'primary_leg_duration', 'primary_leg_connect_duration'
            ]
            
            for col in df.columns:
                if col not in ['called_at_dt'] and col not in numeric_fields:
                    df[col] = df[col].astype(str)
                elif col in numeric_fields:
                    # Convert to numeric, handling None values
                    df[col] = pd.to_numeric(df[col], errors='coerce')
            
            # Create a copy of the DataFrame without the datetime column for JSON serialization
            json_df = df.drop(columns=['called_at_dt'], errors='ignore')
            
            # Store original JSON as a column for variant storage in Snowflake
            df['call_data'] = json_df.apply(lambda row: json.dumps(row.to_dict()), axis=1)
            
            self.logger.info(f"Enhanced normalization complete: {len(df)} rows and {len(df.columns)} columns")
            self.logger.info(f"New columns added: {[col for col in df.columns if col not in ['id', 'called_at', 'duration', 'direction']]}")
            
            return df
            
        except Exception as e:
            self.logger.error(f"Error in enhanced normalization: {str(e)}")
            raise
    
    # BACKWARD COMPATIBILITY: Keep the original function name but use enhanced version
    def normalize_calls_data(self, calls: List[Dict]) -> pd.DataFrame:
        """
        Backward compatibility wrapper - now uses enhanced normalization
        """
        return self.normalize_calls_data_enhanced(calls)
    
    def extract_and_normalize_data(self, single_date: Optional[datetime] = None,
                                 start_date: Optional[datetime] = None,
                                 end_date: Optional[datetime] = None,
                                 use_yesterday: bool = False) -> pd.DataFrame:
        """
        Extract and normalize data based on different date criteria.
        Now uses enhanced normalization by default.
        
        Args:
            single_date: Extract data for a single date
            start_date: Start date for range extraction
            end_date: End date for range extraction
            use_yesterday: Use yesterday filter
            
        Returns:
            Normalized pandas DataFrame with enhanced field extraction
        """
        try:
            if use_yesterday:
                return self.extract_yesterday_data()
            elif single_date:
                return self.extract_single_date_data(single_date)
            elif start_date and end_date:
                return self.extract_date_range_data(start_date, end_date)
            else:
                raise ValueError("Must specify either single_date, date range, or use_yesterday=True")
                
        except Exception as e:
            self.logger.error(f"Error in extract_and_normalize_data: {str(e)}")
            raise
    
    def get_data_summary(self, df: pd.DataFrame) -> Dict:
        """
        Get summary statistics for extracted data.
        Enhanced to show information about new fields.
        
        Args:
            df: DataFrame to summarize
            
        Returns:
            Dictionary containing summary statistics
        """
        if df.empty:
            return {
                "total_records": 0,
                "date_range": None,
                "columns": 0
            }
        
        summary = {
            "total_records": len(df),
            "columns": len(df.columns),
            "column_names": list(df.columns)
        }
        
        # Add date range if called_at_date column exists
        if 'called_at_date' in df.columns:
            summary["date_range"] = {
                "start_date": df['called_at_date'].min(),
                "end_date": df['called_at_date'].max()
            }
        
        # Add information about enhanced fields
        enhanced_fields = [
            'billed_amount', 'agent_name', 'caller_area_code', 'primary_route_name',
            'primary_leg_from_carrier', 'ga_cid', 'rate_center_country'
        ]
        
        field_population = {}
        for field in enhanced_fields:
            if field in df.columns:
                non_null_count = df[field].notna().sum()
                field_population[field] = {
                    'populated_records': int(non_null_count),
                    'population_percentage': round((non_null_count / len(df)) * 100, 2)
                }
        
        summary['enhanced_field_population'] = field_population
        
        return summary
    
    def validate_extracted_data(self, df: pd.DataFrame) -> Tuple[bool, List[str]]:
        """
        Validate extracted data for quality issues.
        Enhanced to check for new fields.
        
        Args:
            df: DataFrame to validate
            
        Returns:
            Tuple of (is_valid, list_of_issues)
        """
        issues = []
        
        if df.empty:
            issues.append("DataFrame is empty")
            return False, issues
        
        # Check for required columns (updated for CTM API)
        required_columns = ['id', 'called_at']  # Updated from 'call_id' to 'id'
        missing_columns = [col for col in required_columns if col not in df.columns]
        if missing_columns:
            issues.append(f"Missing required columns: {missing_columns}")
        
        # Check for null values in key columns
        for col in required_columns:
            if col in df.columns:
                null_count = df[col].isnull().sum()
                if null_count > 0:
                    issues.append(f"Column '{col}' has {null_count} null values")
        
        # Check for duplicate call IDs
        if 'id' in df.columns:
            duplicate_count = df['id'].duplicated().sum()
            if duplicate_count > 0:
                issues.append(f"Found {duplicate_count} duplicate call IDs")
        
        # Validate that enhanced extraction is working
        if 'extraction_method' in df.columns:
            enhanced_count = (df['extraction_method'] == 'enhanced_flattening_v2').sum()
            if enhanced_count == 0:
                issues.append("No records processed with enhanced extraction method")
            elif enhanced_count < len(df):
                issues.append(f"Only {enhanced_count}/{len(df)} records processed with enhanced extraction")
        
        # Check population of key enhanced fields
        key_enhanced_fields = ['billed_amount', 'agent_name', 'primary_route_name']
        for field in key_enhanced_fields:
            if field in df.columns:
                populated_count = df[field].notna().sum()
                population_rate = (populated_count / len(df)) * 100
                if population_rate < 10:  # Less than 10% populated might indicate an issue
                    issues.append(f"Field '{field}' has low population rate: {population_rate:.1f}%")
        
        is_valid = len(issues) == 0
        return is_valid, issues

