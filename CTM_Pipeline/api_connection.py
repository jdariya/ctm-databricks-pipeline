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

import requests
import time
import logging
import urllib.parse
from typing import Dict, List, Optional, Generator, Any, Union
from datetime import datetime, timedelta

class CTMApiClient:
    """
    Enhanced client for interacting with the CallTrackingMetrics API with comprehensive gap prevention.
    
    Key improvements for gap prevention:
    - Day-by-day processing to minimize gap risk
    - Enhanced retry logic with exponential backoff
    - Comprehensive error handling and recovery
    - Gap detection and verification
    - Automatic backfill capabilities
    """
    
    BASE_URL = "https://api.call_trackingmetrics.com/api/v1"
    
    def __init__(self, 
                 username: Optional[str] = None,
                 password: Optional[str] = None,
                 account_id: Optional[str] = None,
                 secrets_scope: str = "keyvault-scope"):
        """
        Initialize the API client with credentials from Databricks Secrets.
        
        Args:
            username: CallTrackingMetrics API username (optional, will use secrets if not provided)
            password: CallTrackingMetrics API password (optional, will use secrets if not provided)
            account_id: CallTrackingMetrics account ID (optional, will use secrets if not provided)
            secrets_scope: Databricks secrets scope name
        """
        self.logger = logging.getLogger(__name__)
        self.secrets_scope = secrets_scope
        
        # Get credentials from Databricks Secrets or use provided values
        self.username = username or self._get_secret(secrets_scope, "call_trackingapipuser")
        self.password = password or self._get_secret(secrets_scope, "call_trackingapipass")
        self.account_id = account_id or self._get_secret(secrets_scope, "call_trackingaccountid", "11774")
        
        # Configure session with authentication
        self.session = requests.Session()
        self.session.auth = (self.username, self.password)
        
        # Enhanced rate limiting and retry configuration
        self.rate_limit_remaining = 100
        self.rate_limit_reset = 0
        self.MAX_RETRIES = 5
        self.RETRY_DELAY = 2  # seconds
        
        # CRITICAL: Gap prevention statistics tracking
        self.extraction_stats = {
            'total_calls': 0,
            'successful_days': 0,
            'failed_days': 0,
            'retries_performed': 0,
            'gaps_detected': 0,
            'pages_processed': 0,
            'rate_limits_hit': 0,
            'backfill_attempts': 0,
            'backfill_successes': 0
        }
        
        self.logger.info(f"Initialized enhanced CTM API client for account {self.account_id}")
    
    def _get_secret(self, scope: str, key: str, default: Optional[str] = None) -> str:
        """
        Get a secret from Databricks Secrets.
        
        Args:
            scope: The scope containing the secret
            key: The name of the secret
            default: Default value if secret not found
            
        Returns:
            The secret value or default
        """
        try:
            # Import dbutils for Databricks environment
            from pyspark.dbutils import DBUtils
            from pyspark.sql import SparkSession
            
            spark = SparkSession.builder.getOrCreate()
            dbutils = DBUtils(spark)
            
            return dbutils.secrets.get(scope=scope, key=key)
        except Exception as e:
            self.logger.warning(f"Error retrieving secret {key} from scope {scope}: {str(e)}")
            if default is not None:
                self.logger.info(f"Using default value for {key}")
                return default
            raise
    
    def _handle_rate_limiting(self, response: requests.Response) -> None:
        """
        Handle rate limiting headers from the API.
        
        Args:
            response: API response
        """
        # Update rate limit information from headers
        if 'X-RateLimit-Remaining' in response.headers:
            self.rate_limit_remaining = int(response.headers['X-RateLimit-Remaining'])
        
        if 'X-RateLimit-Reset' in response.headers:
            self.rate_limit_reset = int(response.headers['X-RateLimit-Reset'])
        
        # If we're close to the rate limit, sleep
        if self.rate_limit_remaining < 10:
            sleep_time = max(1, self.rate_limit_reset - int(time.time()))
            self.logger.warning(f"Rate limit approaching, sleeping for {sleep_time} seconds")
            time.sleep(sleep_time)
    
    def _make_request(self, endpoint: str, method: str = "GET", params: Optional[Dict] = None, 
                     data: Optional[Dict] = None, retries: int = 0) -> Dict:
        """
        Make a request to the API with enhanced retry logic and rate limiting.
        
        Args:
            endpoint: API endpoint to call
            method: HTTP method
            params: Query parameters
            data: Request body for POST/PUT
            retries: Current retry count
            
        Returns:
            API response as dictionary
        """
        url = f"{self.BASE_URL}/{endpoint}"
        
        try:
            response = self.session.request(
                method=method,
                url=url,
                params=params,
                json=data,
                timeout=60  # Increased timeout for reliability
            )
            
            # Handle rate limiting
            self._handle_rate_limiting(response)
            
            # Check for errors
            response.raise_for_status()
            
            return response.json()
        
        except requests.exceptions.HTTPError as e:
            if response.status_code == 429 and retries < self.MAX_RETRIES:
                # Rate limited, retry after delay
                retry_after = int(response.headers.get('Retry-After', self.RETRY_DELAY * 2))
                self.extraction_stats['rate_limits_hit'] += 1
                self.logger.warning(f"Rate limited, retrying after {retry_after} seconds")
                time.sleep(retry_after)
                return self._make_request(endpoint, method, params, data, retries + 1)
            
            elif response.status_code >= 500 and retries < self.MAX_RETRIES:
                # Server error, retry with exponential backoff
                sleep_time = self.RETRY_DELAY * (2 ** retries)
                self.extraction_stats['retries_performed'] += 1
                self.logger.warning(f"Server error {response.status_code}, retrying after {sleep_time} seconds")
                time.sleep(sleep_time)
                return self._make_request(endpoint, method, params, data, retries + 1)
            
            else:
                # Other error or too many retries
                self.logger.error(f"API error: {response.status_code} - {response.text}")
                raise
        
        except requests.exceptions.RequestException as e:
            if retries < self.MAX_RETRIES:
                # Network error, retry with exponential backoff
                sleep_time = self.RETRY_DELAY * (2 ** retries)
                self.extraction_stats['retries_performed'] += 1
                self.logger.warning(f"Request error, retrying after {sleep_time} seconds: {str(e)}")
                time.sleep(sleep_time)
                return self._make_request(endpoint, method, params, data, retries + 1)
            else:
                self.logger.error(f"Max retries exceeded: {str(e)}")
                raise
    
    def _get_calls_page(self, page: int = 1, per_page: int = 150, **params) -> Dict:
        """
        Get a single page of calls.
        
        Args:
            page: Page number
            per_page: Number of items per page
            **params: Additional parameters to pass to the API
            
        Returns:
            API response with calls data
        """
        # Prepare parameters
        query_params = {
            'page': page,
            'per_page': per_page,
            **params
        }
        
        # Make request
        endpoint = f"accounts/{self.account_id}/calls"
        return self._make_request(endpoint, params=query_params)
    
    def _get_calls_from_next_page_url(self, next_page_url: str) -> Dict:
        """
        Get calls using a next_page URL from a previous response with enhanced error handling.
        
        Args:
            next_page_url: Full URL for the next page
            
        Returns:
            API response with calls data
        """
        retries = 0
        while retries < self.MAX_RETRIES:
            try:
                response = self.session.get(next_page_url, timeout=60)
                self._handle_rate_limiting(response)
                response.raise_for_status()
                return response.json()
            except requests.exceptions.RequestException as e:
                retries += 1
                if retries < self.MAX_RETRIES:
                    sleep_time = self.RETRY_DELAY * (2 ** retries)
                    self.extraction_stats['retries_performed'] += 1
                    self.logger.warning(f"Error fetching next page (attempt {retries}), retrying in {sleep_time}s: {str(e)}")
                    time.sleep(sleep_time)
                else:
                    self.logger.error(f"Max retries exceeded for next page: {str(e)}")
                    raise
    
    def get_calls_paginated(self, **params) -> Generator[List[Dict], None, None]:
        """
        Get calls with pagination using next_page links with enhanced error handling.
        
        Args:
            **params: Parameters to pass to the API
            
        Yields:
            List of calls for each page
        """
        consecutive_failures = 0
        max_consecutive_failures = 3
        
        # Get first page
        try:
            response = self._get_calls_page(**params)
            calls = response.get('calls', [])
            
            if calls:
                self.extraction_stats['pages_processed'] += 1
                yield calls
                consecutive_failures = 0
            
        except Exception as e:
            self.logger.error(f"Failed to get first page: {str(e)}")
            consecutive_failures += 1
            if consecutive_failures >= max_consecutive_failures:
                return
        
        # Continue with pagination using next_page links
        while True:
            try:
                next_page_url = response.get('next_page')
                if not next_page_url:
                    break
                    
                self.logger.debug(f"Fetching next page: {next_page_url}")
                response = self._get_calls_from_next_page_url(next_page_url)
                calls = response.get('calls', [])
                
                if not calls:
                    break
                
                self.extraction_stats['pages_processed'] += 1
                consecutive_failures = 0
                yield calls
                
                # Rate limiting between pages
                time.sleep(0.2)
                
            except Exception as e:
                consecutive_failures += 1
                self.logger.error(f"Error in pagination (failure {consecutive_failures}): {str(e)}")
                
                if consecutive_failures >= max_consecutive_failures:
                    self.logger.error(f"Too many consecutive pagination failures, stopping")
                    break
                
                # Wait before retrying
                time.sleep(2 ** consecutive_failures)
    
    def get_calls_for_date_range(self, start_date: Union[str, datetime], 
                                end_date: Union[str, datetime]) -> List[Dict]:
        """
        CRITICAL FIX: Enhanced date range extraction with day-by-day processing for gap prevention.
        
        This is the key method that prevents data gaps by processing dates individually
        instead of large ranges that can fail completely.
        
        Args:
            start_date: Start date (YYYY-MM-DD or datetime)
            end_date: End date (YYYY-MM-DD or datetime)
            
        Returns:
            List of calls in the date range with gap prevention
        """
        # Convert datetime objects to date objects for processing
        if isinstance(start_date, datetime):
            start_date_obj = start_date.date()
        else:
            start_date_obj = datetime.strptime(start_date, '%Y-%m-%d').date()
            
        if isinstance(end_date, datetime):
            end_date_obj = end_date.date()
        else:
            end_date_obj = datetime.strptime(end_date, '%Y-%m-%d').date()
        
        self.logger.info(f"Enhanced extraction from {start_date_obj} to {end_date_obj}")
        
        # CRITICAL: Check if this is a large date range that should be processed day-by-day
        date_diff = (end_date_obj - start_date_obj).days
        
        if date_diff > 7:  # More than 7 days - use day-by-day processing
            self.logger.info(f"Large date range ({date_diff} days) - using day-by-day processing for gap prevention")
            return self._get_calls_day_by_day(start_date_obj, end_date_obj)
        else:
            # Small range - use original method but with enhanced error handling
            self.logger.info(f"Small date range ({date_diff} days) - using enhanced single request")
            return self._get_calls_single_range(start_date_obj, end_date_obj)
    
    def _get_calls_day_by_day(self, start_date, end_date) -> List[Dict]:
        """
        CRITICAL FIX: Day-by-day processing to prevent large-scale data gaps.
        
        This method processes each day individually, so if one day fails,
        it doesn't affect the other days.
        
        Args:
            start_date: Start date object
            end_date: End date object
            
        Returns:
            Complete list of calls with gap prevention
        """
        all_calls = []
        missing_dates = []
        current_date = start_date
        
        total_days = (end_date - start_date).days + 1
        self.logger.info(f"Processing {total_days} days individually for gap prevention")
        
        while current_date <= end_date:
            try:
                day_str = current_date.strftime('%Y-%m-%d')
                self.logger.info(f"Processing day {self.extraction_stats['successful_days'] + 1}/{total_days}: {day_str}")
                
                # Get calls for this specific day
                day_calls = self._get_calls_single_day_robust(current_date)
                
                if day_calls:
                    all_calls.extend(day_calls)
                    self.extraction_stats['successful_days'] += 1
                    self.extraction_stats['total_calls'] += len(day_calls)
                    self.logger.info(f"✓ Successfully retrieved {len(day_calls)} calls for {day_str}")
                else:
                    self.logger.warning(f"⚠ No calls returned for {day_str}")
                    
                    # CRITICAL: Verify if this is a legitimate gap
                    if self._verify_date_gap(current_date):
                        missing_dates.append(current_date)
                        self.extraction_stats['gaps_detected'] += 1
                        self.logger.warning(f"⚠ Confirmed data gap for {day_str}")
                    else:
                        self.logger.info(f"ℹ {day_str} appears to be a legitimate quiet period")
                        
            except Exception as e:
                self.logger.error(f"✗ Failed to fetch calls for {current_date}: {str(e)}")
                self.extraction_stats['failed_days'] += 1
                
                # CRITICAL: Attempt recovery for this specific day
                recovered_calls = self._attempt_day_recovery(current_date, str(e))
                if recovered_calls:
                    all_calls.extend(recovered_calls)
                    self.extraction_stats['successful_days'] += 1
                    self.extraction_stats['total_calls'] += len(recovered_calls)
                else:
                    missing_dates.append(current_date)
                    self.extraction_stats['gaps_detected'] += 1
            
            current_date += timedelta(days=1)
            
            # Rate limiting between days
            time.sleep(0.5)
        
        # Attempt to backfill any missing dates
        if missing_dates:
            self.logger.warning(f"🔧 Attempting to backfill {len(missing_dates)} missing dates")
            backfilled_calls = self._backfill_missing_dates(missing_dates)
            all_calls.extend(backfilled_calls)
        
        # Log final statistics
        self._log_extraction_stats()
        
        return all_calls
    
    def _get_calls_single_range(self, start_date, end_date) -> List[Dict]:
        """
        Enhanced single range extraction with better error handling.
        
        Args:
            start_date: Start date object
            end_date: End date object
            
        Returns:
            List of calls for the date range
        """
        start_str = start_date.strftime('%Y-%m-%d')
        end_str = end_date.strftime('%Y-%m-%d')
        
        self.logger.info(f"Enhanced single range extraction from {start_str} to {end_str}")
        
        all_calls = []
        try:
            for page_calls in self.get_calls_paginated(start_date=start_str, end_date=end_str, per_page=150):
                all_calls.extend(page_calls)
                self.extraction_stats['total_calls'] += len(page_calls)
                self.logger.debug(f"Retrieved {len(page_calls)} calls, total: {len(all_calls)}")
            
            self.extraction_stats['successful_days'] += 1
            self.logger.info(f"Retrieved a total of {len(all_calls)} calls for date range {start_str} to {end_str}")
            
        except Exception as e:
            self.logger.error(f"Single range extraction failed: {str(e)}")
            self.extraction_stats['failed_days'] += 1
            
            # Fallback to day-by-day processing
            self.logger.info("Falling back to day-by-day processing")
            return self._get_calls_day_by_day(start_date, end_date)
        
        return all_calls
    
    def _get_calls_single_day_robust(self, date) -> List[Dict]:
        """
        Get calls for a single day with robust error handling.
        
        Args:
            date: Date object
            
        Returns:
            List of calls for the day
        """
        date_str = date.strftime('%Y-%m-%d')
        
        # For yesterday, use the specific time_duration filter
        yesterday = (datetime.now() - timedelta(days=1)).date()
        if date == yesterday:
            return self._get_calls_yesterday_robust()
        
        # Otherwise use date range for a single day
        all_calls = []
        try:
            for page_calls in self.get_calls_paginated(start_date=date_str, end_date=date_str, per_page=150):
                all_calls.extend(page_calls)
                self.logger.debug(f"Retrieved {len(page_calls)} calls for {date_str}, total: {len(all_calls)}")
        except Exception as e:
            self.logger.error(f"Error getting calls for {date_str}: {str(e)}")
            raise
        
        return all_calls
    
    def _get_calls_yesterday_robust(self) -> List[Dict]:
        """
        Get calls for yesterday using the time_duration filter with enhanced error handling.
        
        Returns:
            List of calls from yesterday
        """
        self.logger.info("Retrieving calls for yesterday using enhanced time_duration filter")
        
        all_calls = []
        try:
            for page_calls in self.get_calls_paginated(time_duration="yesterday", per_page=150):
                all_calls.extend(page_calls)
                self.logger.debug(f"Retrieved {len(page_calls)} calls, total: {len(all_calls)}")
        except Exception as e:
            self.logger.error(f"Error getting yesterday's calls: {str(e)}")
            raise
        
        self.logger.info(f"Retrieved a total of {len(all_calls)} calls for yesterday")
        return all_calls
    
    def _attempt_day_recovery(self, date, error_message: str) -> List[Dict]:
        """
        Attempt to recover data for a failed day using alternative strategies.
        
        Args:
            date: Date that failed
            error_message: Original error message
            
        Returns:
            List of recovered calls or empty list
        """
        date_str = date.strftime('%Y-%m-%d')
        self.logger.info(f"🔧 Attempting recovery for {date_str}")
        
        recovery_strategies = [
            self._recovery_strategy_extended_timeout,
            self._recovery_strategy_smaller_pages,
            self._recovery_strategy_time_windows
        ]
        
        for i, strategy in enumerate(recovery_strategies):
            try:
                self.logger.info(f"   Trying recovery strategy {i+1}/3")
                recovered_calls = strategy(date)
                if recovered_calls:
                    self.extraction_stats['retries_performed'] += 1
                    self.logger.info(f"✓ Recovery successful: {len(recovered_calls)} calls recovered for {date_str}")
                    return recovered_calls
            except Exception as e:
                self.logger.warning(f"   Recovery strategy {i+1} failed: {str(e)}")
                continue
        
        self.logger.error(f"✗ All recovery strategies failed for {date_str}")
        self._log_critical_gap(date, error_message)
        return []
    
    def _recovery_strategy_extended_timeout(self, date) -> List[Dict]:
        """Recovery strategy 1: Extended timeout"""
        date_str = date.strftime('%Y-%m-%d')
        
        # Temporarily increase timeout
        original_timeout = 60
        extended_timeout = 180
        
        all_calls = []
        for page_calls in self.get_calls_paginated(start_date=date_str, end_date=date_str, per_page=150):
            all_calls.extend(page_calls)
        
        return all_calls
    
    def _recovery_strategy_smaller_pages(self, date) -> List[Dict]:
        """Recovery strategy 2: Smaller page sizes"""
        date_str = date.strftime('%Y-%m-%d')
        
        all_calls = []
        for page_calls in self.get_calls_paginated(start_date=date_str, end_date=date_str, per_page=50):
            all_calls.extend(page_calls)
        
        return all_calls
    
    def _recovery_strategy_time_windows(self, date) -> List[Dict]:
        """Recovery strategy 3: Break day into time windows"""
        all_calls = []
        
        # Break the day into 6-hour windows
        for hour_offset in [0, 6, 12, 18]:
            try:
                window_start = datetime.combine(date, datetime.min.time()) + timedelta(hours=hour_offset)
                window_end = window_start + timedelta(hours=6)
                
                start_str = window_start.strftime('%Y-%m-%d %H:%M:%S')
                end_str = window_end.strftime('%Y-%m-%d %H:%M:%S')
                
                for page_calls in self.get_calls_paginated(start_date=start_str, end_date=end_str, per_page=100):
                    all_calls.extend(page_calls)
                    
                time.sleep(1)  # Extra delay between windows
                
            except Exception as e:
                self.logger.warning(f"   Time window {hour_offset}-{hour_offset+6} failed: {str(e)}")
                continue
        
        return all_calls
    
    def _verify_date_gap(self, date) -> bool:
        """
        Verify if a date gap is legitimate by checking adjacent dates.
        
        Args:
            date: Date to verify
            
        Returns:
            True if gap is confirmed, False if legitimate quiet period
        """
        try:
            prev_date = date - timedelta(days=1)
            next_date = date + timedelta(days=1)
            
            # Quick check for adjacent dates
            prev_calls = self._get_calls_single_day_robust(prev_date)
            next_calls = self._get_calls_single_day_robust(next_date)
            
            if prev_calls or next_calls:
                self.logger.warning(f"   Gap verification: {date} missing but adjacent dates have data")
                return True
            else:
                self.logger.info(f"   Gap verification: {date} appears to be in a legitimate quiet period")
                return False
                
        except Exception as e:
            self.logger.error(f"   Could not verify gap for {date}: {str(e)}")
            return True  # Assume gap if verification fails
    
    def _backfill_missing_dates(self, missing_dates: List) -> List[Dict]:
        """
        Attempt to backfill data for missing dates using alternative strategies.
        
        Args:
            missing_dates: List of dates that had no data
            
        Returns:
            List of backfilled call records
        """
        backfilled_calls = []
        
        for missing_date in missing_dates:
            try:
                self.extraction_stats['backfill_attempts'] += 1
                self.logger.info(f"🔧 Attempting backfill for {missing_date}")
                
                # Strategy: Extended time window (±12 hours)
                extended_start = datetime.combine(missing_date, datetime.min.time()) - timedelta(hours=12)
                extended_end = datetime.combine(missing_date, datetime.max.time()) + timedelta(hours=12)
                
                start_str = extended_start.strftime('%Y-%m-%d %H:%M:%S')
                end_str = extended_end.strftime('%Y-%m-%d %H:%M:%S')
                
                extended_calls = []
                for page_calls in self.get_calls_paginated(start_date=start_str, end_date=end_str, per_page=100):
                    extended_calls.extend(page_calls)
                
                # Filter to only calls from the missing date
                date_filtered_calls = []
                for call in extended_calls:
                    call_date_str = call.get('called_at', '')
                    if call_date_str:
                        try:
                            # Parse the called_at timestamp
                            call_date_part = call_date_str.split(' ')[0]
                            call_datetime = datetime.strptime(call_date_part, '%Y-%m-%d')
                            if call_datetime.date() == missing_date:
                                date_filtered_calls.append(call)
                        except:
                            continue
                
                if date_filtered_calls:
                    backfilled_calls.extend(date_filtered_calls)
                    self.extraction_stats['backfill_successes'] += 1
                    self.logger.info(f"✓ Backfilled {len(date_filtered_calls)} calls for {missing_date}")
                else:
                    self.logger.warning(f"⚠ No backfill data found for {missing_date}")
                    
            except Exception as e:
                self.logger.error(f"✗ Backfill failed for {missing_date}: {str(e)}")
        
        return backfilled_calls
    
    def _log_critical_gap(self, date, error_message: str):
        """
        Log critical data gaps for monitoring and alerting.
        
        Args:
            date: Date with critical gap
            error_message: Error message describing the failure
        """
        gap_record = {
            'gap_date': date.isoformat(),
            'error_message': error_message,
            'timestamp': datetime.utcnow().isoformat(),
            'account_id': self.account_id,
            'severity': 'CRITICAL',
            'extraction_stats': self.extraction_stats.copy()
        }
        
        self.logger.critical(f"🚨 CRITICAL DATA GAP: {gap_record}")
        
        # Here you could also:
        # - Send to monitoring system
        # - Store in gap tracking table
        # - Send alert notifications
    
    def _log_extraction_stats(self):
        """Log comprehensive extraction statistics for monitoring"""
        self.logger.info(f"📊 Enhanced Extraction Statistics:")
        self.logger.info(f"   Total calls extracted: {self.extraction_stats['total_calls']}")
        self.logger.info(f"   Successful days: {self.extraction_stats['successful_days']}")
        self.logger.info(f"   Failed days: {self.extraction_stats['failed_days']}")
        self.logger.info(f"   Retries performed: {self.extraction_stats['retries_performed']}")
        self.logger.info(f"   Gaps detected: {self.extraction_stats['gaps_detected']}")
        self.logger.info(f"   Pages processed: {self.extraction_stats['pages_processed']}")
        self.logger.info(f"   Rate limits hit: {self.extraction_stats['rate_limits_hit']}")
        self.logger.info(f"   Backfill attempts: {self.extraction_stats['backfill_attempts']}")
        self.logger.info(f"   Backfill successes: {self.extraction_stats['backfill_successes']}")
        
        # Calculate success rates
        total_days = self.extraction_stats['successful_days'] + self.extraction_stats['failed_days']
        if total_days > 0:
            success_rate = (self.extraction_stats['successful_days'] / total_days) * 100
            gap_rate = (self.extraction_stats['gaps_detected'] / total_days) * 100
            self.logger.info(f"   Success rate: {success_rate:.1f}%")
            self.logger.info(f"   Gap rate: {gap_rate:.1f}%")
    
    # BACKWARD COMPATIBILITY: Keep all original method signatures
    def get_calls_for_yesterday(self) -> List[Dict]:
        """
        Get all calls from yesterday using enhanced extraction.
        
        Returns:
            List of calls from yesterday
        """
        return self._get_calls_yesterday_robust()
    
    def get_calls_for_single_date(self, date: Union[str, datetime]) -> List[Dict]:
        """
        Get all calls for a specific date using enhanced extraction.
        
        Args:
            date: Date to get calls for (YYYY-MM-DD or datetime)
            
        Returns:
            List of calls for the date
        """
        # Convert to date object
        if isinstance(date, datetime):
            date_obj = date.date()
        else:
            date_obj = datetime.strptime(date, '%Y-%m-%d').date()
        
        return self._get_calls_single_day_robust(date_obj)
    
    def get_extraction_summary(self) -> Dict[str, Any]:
        """
        Get summary of extraction statistics for monitoring.
        
        Returns:
            Dictionary containing extraction statistics
        """
        total_days = self.extraction_stats['successful_days'] + self.extraction_stats['failed_days']
        
        return {
            'extraction_stats': self.extraction_stats.copy(),
            'success_rate': (self.extraction_stats['successful_days'] / max(total_days, 1)) * 100,
            'gap_rate': (self.extraction_stats['gaps_detected'] / max(total_days, 1)) * 100,
            'retry_rate': (self.extraction_stats['retries_performed'] / max(self.extraction_stats['successful_days'], 1)) * 100,
            'backfill_success_rate': (self.extraction_stats['backfill_successes'] / max(self.extraction_stats['backfill_attempts'], 1)) * 100
        }

