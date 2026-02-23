# Databricks notebook source
# MAGIC %md
# MAGIC # CallTrackingMetrics Data Pipeline Documentation
# MAGIC
# MAGIC ## Table of Contents
# MAGIC 1. [Overview](#overview)
# MAGIC 2. [Architecture](#architecture)
# MAGIC 3. [Prerequisites](#prerequisites)
# MAGIC 4. [Installation Guide](#installation-guide)
# MAGIC 5. [Configuration](#configuration)
# MAGIC 6. [Pipeline Components](#pipeline-components)
# MAGIC 7. [Job Scheduling](#job-scheduling)
# MAGIC 8. [Monitoring & Maintenance](#monitoring--maintenance)
# MAGIC 9. [Troubleshooting](#troubleshooting)
# MAGIC 10. [Production Deployment](#production-deployment)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Overview
# MAGIC
# MAGIC ### Purpose
# MAGIC The CallTrackingMetrics (CTM) Data Pipeline is an enterprise-grade data integration solution that extracts call activity data from the CallTrackingMetrics API and loads it into Snowflake via Azure Blob Storage. The pipeline supports both historical data loading and automated daily incremental updates with built-in data quality validation and monitoring.
# MAGIC
# MAGIC ### Key Features
# MAGIC - **MERGE-based operations** for duplicate-safe data loading
# MAGIC - **Historical data loading** with chunked processing for large datasets
# MAGIC - **Daily incremental updates** with automatic scheduling
# MAGIC - **Monthly rehydration** for data accuracy and completeness
# MAGIC - **Comprehensive monitoring** and data quality validation
# MAGIC - **Azure Key Vault integration** for secure credential management
# MAGIC - **Partitioned storage** in Azure Blob Storage for optimal performance
# MAGIC - **Production-ready CI/CD** capabilities
# MAGIC
# MAGIC ### Data Flow
# MAGIC ```
# MAGIC CallTrackingMetrics API → Azure Blob Storage → Snowflake
# MAGIC                      ↓
# MAGIC               Monitoring & Validation
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Architecture
# MAGIC
# MAGIC ### System Components
# MAGIC
# MAGIC #### 1. Data Sources
# MAGIC - **CallTrackingMetrics API**: Primary data source for call activity data
# MAGIC - **Authentication**: Username/password authentication via Azure Key Vault
# MAGIC
# MAGIC #### 2. Storage Layer
# MAGIC - **Azure Blob Storage**: Intermediate storage for raw data files
# MAGIC - **Container**: `call_trackingmetrics`
# MAGIC - **Partitioning**: `year=YYYY/month=MM/day=DD/`
# MAGIC - **Format**: Parquet files for optimal compression and performance
# MAGIC
# MAGIC #### 3. Data Warehouse
# MAGIC - **Snowflake**: Target data warehouse
# MAGIC - **Database**: `LANDING_DEV` (DEV) / `LANDING_PROD` (PROD)
# MAGIC - **Schema**: `CALL_TRACKING`
# MAGIC - **Tables**: 
# MAGIC   - `CALL_TRACKINGMETRICSTEST`: Main data table
# MAGIC   - `CALL_TRACKINGINGESTIONLOGTEST`: Ingestion audit log
# MAGIC
# MAGIC #### 4. Processing Engine
# MAGIC - **Databricks**: Data processing and orchestration platform
# MAGIC - **Runtime**: Python 3.11 with pre-installed libraries
# MAGIC - **Cluster**: Shared or dedicated compute resources
# MAGIC
# MAGIC #### 5. Security & Configuration
# MAGIC - **Azure Key Vault**: Secure credential storage
# MAGIC - **Secrets Scope**: `keyvault-scope` in Databricks
# MAGIC - **Private Key Authentication**: For Snowflake connections
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Prerequisites
# MAGIC
# MAGIC ### Azure Resources
# MAGIC - **Azure Blob Storage Account**: For intermediate data storage
# MAGIC - **Azure Key Vault**: For secure credential management
# MAGIC - **Databricks Workspace**: For data processing and job scheduling
# MAGIC
# MAGIC ### Snowflake Resources
# MAGIC - **Snowflake Account**: Target data warehouse
# MAGIC - **Database and Schema**: Pre-created with appropriate permissions
# MAGIC - **Service Account**: With read/write permissions to target tables
# MAGIC
# MAGIC ### CallTrackingMetrics API
# MAGIC - **API Account**: Active CallTrackingMetrics account
# MAGIC - **API Credentials**: Username and password for API access
# MAGIC - **API Access**: Permissions to read call activity data
# MAGIC
# MAGIC ### Required Secrets in Azure Key Vault
# MAGIC ```
# MAGIC call_tracking:epipuser     # CTM API username
# MAGIC call_tracking:epipass      # CTM API password
# MAGIC snowflake-private-key     # Snowflake private key (PEM format)
# MAGIC storage-connection-string # Azure Storage connection string
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Installation Guide
# MAGIC
# MAGIC ### Step 1: Create Databricks Workspace Structure
# MAGIC
# MAGIC 1. **Create main folder**:
# MAGIC    ```
# MAGIC    /CTM_Pipeline/
# MAGIC    ```
# MAGIC
# MAGIC 2. **Upload Python modules** to `/CTM_Pipeline/`:
# MAGIC    - `api_connection.py`
# MAGIC    - `data_extraction.py`
# MAGIC    - `azure_storage.py`
# MAGIC    - `snowflake_integration.py`
# MAGIC    - `pipeline_orchestration.py`
# MAGIC    - `pipeline_validation.py`
# MAGIC    - `__init__.py`
# MAGIC
# MAGIC 3. **Create notebooks** in `/CTM_Pipeline/`:
# MAGIC    - `Historical_Load`
# MAGIC    - `Incremental_Load`
# MAGIC    - `Validation_Notebook`
# MAGIC    - `Pipeline_Monitoring`
# MAGIC
# MAGIC ### Step 2: Configure Azure Key Vault Integration
# MAGIC
# MAGIC 1. **Create secrets scope** in Databricks:
# MAGIC    ```bash
# MAGIC    databricks secrets create-scope --scope keyvault-scope --scope-backend-type AZURE_KEYVAULT --resource-id <key-vault-resource-id>
# MAGIC    ```
# MAGIC
# MAGIC 2. **Verify secrets access**:
# MAGIC    ```python
# MAGIC    dbutils.secrets.get(scope="keyvault-scope", key="call_tracking:epipuser")
# MAGIC    ```
# MAGIC
# MAGIC ### Step 3: Install Required Libraries
# MAGIC
# MAGIC **On your Databricks cluster, install**:
# MAGIC - `snowflake-connector-python`
# MAGIC - `azure-storage-blob`
# MAGIC - `requests`
# MAGIC - `pandas`
# MAGIC - `pyarrow`
# MAGIC
# MAGIC ### Step 4: Create Snowflake Tables
# MAGIC
# MAGIC ```sql
# MAGIC -- Main data table
# MAGIC CREATE TABLE IF NOT EXISTS CALL_TRACKING.CALL_TRACKINGMETRICSTEST (
# MAGIC     ID VARCHAR(16777216),
# MAGIC     CALLED_AT VARCHAR(16777216),
# MAGIC     -- ... other columns as needed
# MAGIC     INGESTION_TIMESTAMP TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
# MAGIC     LAST_UPDATED TIMESTAMP DEFAULT CURRENT_TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC -- Ingestion log table
# MAGIC CREATE TABLE IF NOT EXISTS CALL_TRACKING.CALL_TRACKINGINGESTIONLOGTEST (
# MAGIC     INGESTION_TIMESTAMP TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
# MAGIC     DATA_START_DATE DATE,
# MAGIC     DATA_END_DATE DATE,
# MAGIC     RECORDS_PROCESSED INTEGER,
# MAGIC     LOAD_TYPE VARCHAR(50),
# MAGIC     IS_HISTORIC BOOLEAN,
# MAGIC     STATUS VARCHAR(20),
# MAGIC     ERROR_MESSAGE VARCHAR(16777216)
# MAGIC );
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Configuration
# MAGIC
# MAGIC ### Environment-Specific Settings
# MAGIC
# MAGIC #### Development Environment
# MAGIC ```json
# MAGIC {
# MAGIC   "environment": "dev",
# MAGIC   "secrets_scope": "keyvault-scope",
# MAGIC   "snowflake_database": "LANDING_DEV",
# MAGIC   "snowflake_schema": "CALL_TRACKING",
# MAGIC   "storage_container": "call_trackingmetrics",
# MAGIC   "api_base_url": "https://api.call_trackingmetrics.com/api/v1"
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC #### Production Environment
# MAGIC ```json
# MAGIC {
# MAGIC   "environment": "prod",
# MAGIC   "secrets_scope": "keyvault-scope-prod",
# MAGIC   "snowflake_database": "LANDING_PROD",
# MAGIC   "snowflake_schema": "CALL_TRACKING",
# MAGIC   "storage_container": "call_trackingmetrics-prod",
# MAGIC   "api_base_url": "https://api.call_trackingmetrics.com/api/v1"
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC ### Pipeline Parameters
# MAGIC
# MAGIC #### Historical Load Parameters
# MAGIC - `start_date`: Start date for data extraction (default: 2023-01-01)
# MAGIC - `end_date`: End date for data extraction (default: yesterday)
# MAGIC - `load_type`: Type of load operation (`historical` or `rehydration`)
# MAGIC
# MAGIC #### Incremental Load Parameters
# MAGIC - `date`: Target date for incremental load (default: yesterday)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Pipeline Components
# MAGIC
# MAGIC ### 1. API Connection (`api_connection.py`)
# MAGIC **Purpose**: Manages authentication and API communication with CallTrackingMetrics
# MAGIC
# MAGIC **Key Features**:
# MAGIC - Secure credential retrieval from Azure Key Vault
# MAGIC - Automatic retry logic with exponential backoff
# MAGIC - Rate limiting compliance
# MAGIC - Pagination handling
# MAGIC
# MAGIC **Usage**:
# MAGIC ```python
# MAGIC from api_connection import CTMAPIConnection
# MAGIC
# MAGIC api = CTMAPIConnection(secrets_scope="keyvault-scope")
# MAGIC calls = api.get_calls_for_date_range(start_date, end_date)
# MAGIC ```
# MAGIC
# MAGIC ### 2. Data Extraction (`data_extraction.py`)
# MAGIC **Purpose**: Extracts and normalizes call data from the CTM API
# MAGIC
# MAGIC **Key Features**:
# MAGIC - Date range processing with chunking
# MAGIC - Data normalization and flattening
# MAGIC - JSON field extraction
# MAGIC - Data type conversion
# MAGIC
# MAGIC **Usage**:
# MAGIC ```python
# MAGIC from data_extraction import DataExtractor
# MAGIC
# MAGIC extractor = DataExtractor(secrets_scope="keyvault-scope")
# MAGIC df = extractor.extract_calls_for_date_range(start_date, end_date)
# MAGIC ```
# MAGIC
# MAGIC ### 3. Azure Storage (`azure_storage.py`)
# MAGIC **Purpose**: Manages data storage in Azure Blob Storage
# MAGIC
# MAGIC **Key Features**:
# MAGIC - Partitioned storage by date
# MAGIC - Parquet format for optimal compression
# MAGIC - Automatic container management
# MAGIC - Error handling and retry logic
# MAGIC
# MAGIC **Usage**:
# MAGIC ```python
# MAGIC from azure_storage import AzureBlobStorage
# MAGIC
# MAGIC storage = AzureBlobStorage(secrets_scope="keyvault-scope")
# MAGIC blob_path = storage.save_dataframe(df, date, filename)
# MAGIC ```
# MAGIC
# MAGIC ### 4. Snowflake Integration (`snowflake_integration.py`)
# MAGIC **Purpose**: Manages data loading into Snowflake with MERGE operations
# MAGIC
# MAGIC **Key Features**:
# MAGIC - MERGE-based operations for duplicate prevention
# MAGIC - Temporary table staging
# MAGIC - Automatic table creation
# MAGIC - Comprehensive error handling
# MAGIC - Ingestion logging
# MAGIC
# MAGIC **Usage**:
# MAGIC ```python
# MAGIC from snowflake_integration import SnowflakeIntegration
# MAGIC
# MAGIC snowflake = SnowflakeIntegration(secrets_scope="keyvault-scope")
# MAGIC success = snowflake.load_dataframe_to_snowflake(df, date, filename)
# MAGIC ```
# MAGIC
# MAGIC ### 5. Pipeline Orchestration (`pipeline_orchestration.py`)
# MAGIC **Purpose**: Coordinates the entire data pipeline workflow
# MAGIC
# MAGIC **Key Features**:
# MAGIC - End-to-end workflow orchestration
# MAGIC - Error handling and rollback
# MAGIC - Progress tracking and logging
# MAGIC - Data integrity validation
# MAGIC
# MAGIC **Usage**:
# MAGIC ```python
# MAGIC from pipeline_orchestration import PipelineOrchestrator
# MAGIC
# MAGIC orchestrator = PipelineOrchestrator(secrets_scope="keyvault-scope")
# MAGIC result = orchestrator.run_historical_load(start_date, end_date)
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Job Scheduling
# MAGIC
# MAGIC ### 1. Daily Incremental Load Job
# MAGIC
# MAGIC **Job Name**: `CTM_Daily_Incremental_Load`
# MAGIC
# MAGIC **Configuration**:
# MAGIC - **Notebook**: `/CTM_Pipeline/Incremental_Load`
# MAGIC - **Schedule**: Daily at 1:00 AM ET (`0 0 1 * * ?`)
# MAGIC - **Parameters**: 
# MAGIC   - `date`: (empty - defaults to yesterday)
# MAGIC - **Timeout**: 2 hours
# MAGIC - **Max Retries**: 1
# MAGIC
# MAGIC **Purpose**: Loads previous day's call data incrementally
# MAGIC
# MAGIC ### 2. Monthly Historical Rehydration Job
# MAGIC
# MAGIC **Job Name**: `CTM_Monthly_Historical_Rehydration_Merge`
# MAGIC
# MAGIC **Configuration**:
# MAGIC - **Notebook**: `/CTM_Pipeline/Historical_Load`
# MAGIC - **Schedule**: Monthly on 1st at 6:00 AM ET (`0 0 6 1 * ?`)
# MAGIC - **Parameters**:
# MAGIC   - `load_type`: `rehydration`
# MAGIC   - `start_date`: `2023-01-01`
# MAGIC   - `end_date`: (empty - defaults to yesterday)
# MAGIC - **Timeout**: 4 hours
# MAGIC - **Max Retries**: 1
# MAGIC
# MAGIC **Purpose**: Refreshes all historical data to ensure accuracy and completeness
# MAGIC
# MAGIC ### 3. Daily Pipeline Monitoring Job
# MAGIC
# MAGIC **Job Name**: `CTM_Pipeline_Monitoring`
# MAGIC
# MAGIC **Configuration**:
# MAGIC - **Notebook**: `/CTM_Pipeline/Pipeline_Monitoring`
# MAGIC - **Schedule**: Daily at 7:00 AM ET (`0 0 7 * * ?`)
# MAGIC - **Parameters**: None
# MAGIC - **Timeout**: 30 minutes
# MAGIC - **Max Retries**: 2
# MAGIC
# MAGIC **Purpose**: Monitors pipeline health and data quality
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Monitoring & Maintenance
# MAGIC
# MAGIC ### Data Quality Checks
# MAGIC
# MAGIC #### 1. Duplicate Detection
# MAGIC ```sql
# MAGIC SELECT COUNT(*) as duplicate_count
# MAGIC FROM (
# MAGIC     SELECT ID, COUNT(*) as cnt
# MAGIC     FROM CALL_TRACKING.CALL_TRACKINGMETRICSTEST
# MAGIC     GROUP BY ID
# MAGIC     HAVING COUNT(*) > 1
# MAGIC );
# MAGIC ```
# MAGIC
# MAGIC #### 2. Data Freshness
# MAGIC ```sql
# MAGIC SELECT 
# MAGIC     MAX(INGESTION_TIMESTAMP) as latest_ingestion,
# MAGIC     DATEDIFF(day, MAX(INGESTION_TIMESTAMP), CURRENT_TIMESTAMP) as days_old
# MAGIC FROM CALL_TRACKING.CALL_TRACKINGMETRICSTEST;
# MAGIC ```
# MAGIC
# MAGIC #### 3. Record Count Validation
# MAGIC ```sql
# MAGIC SELECT 
# MAGIC     COUNT(*) as total_records,
# MAGIC     COUNT(DISTINCT ID) as unique_records,
# MAGIC     MIN(INGESTION_TIMESTAMP) as earliest_ingestion,
# MAGIC     MAX(INGESTION_TIMESTAMP) as latest_ingestion
# MAGIC FROM CALL_TRACKING.CALL_TRACKINGMETRICSTEST;
# MAGIC ```
# MAGIC
# MAGIC ### Performance Monitoring
# MAGIC
# MAGIC #### 1. Ingestion Statistics
# MAGIC ```sql
# MAGIC SELECT 
# MAGIC     DATE(INGESTION_TIMESTAMP) as ingestion_date,
# MAGIC     LOAD_TYPE,
# MAGIC     SUM(RECORDS_PROCESSED) as total_records,
# MAGIC     COUNT(*) as load_count,
# MAGIC     AVG(RECORDS_PROCESSED) as avg_records_per_load
# MAGIC FROM CALL_TRACKING.CALL_TRACKINGINGESTIONLOGTEST
# MAGIC WHERE INGESTION_TIMESTAMP >= CURRENT_DATE - 30
# MAGIC GROUP BY DATE(INGESTION_TIMESTAMP), LOAD_TYPE
# MAGIC ORDER BY ingestion_date DESC;
# MAGIC ```
# MAGIC
# MAGIC #### 2. Error Tracking
# MAGIC ```sql
# MAGIC SELECT 
# MAGIC     DATE(INGESTION_TIMESTAMP) as error_date,
# MAGIC     LOAD_TYPE,
# MAGIC     ERROR_MESSAGE,
# MAGIC     COUNT(*) as error_count
# MAGIC FROM CALL_TRACKING.CALL_TRACKINGINGESTIONLOGTEST
# MAGIC WHERE STATUS = 'FAILED'
# MAGIC AND INGESTION_TIMESTAMP >= CURRENT_DATE - 30
# MAGIC GROUP BY DATE(INGESTION_TIMESTAMP), LOAD_TYPE, ERROR_MESSAGE
# MAGIC ORDER BY error_date DESC;
# MAGIC ```
# MAGIC
# MAGIC ### Alerting Configuration
# MAGIC
# MAGIC #### Email Notifications
# MAGIC - **Job Failures**: Immediate notification to data team
# MAGIC - **Data Quality Issues**: Daily summary of validation failures
# MAGIC - **Performance Degradation**: Weekly performance reports
# MAGIC
# MAGIC #### Monitoring Thresholds
# MAGIC - **Data Freshness**: Alert if data is > 2 days old
# MAGIC - **Error Rate**: Alert if > 5% of loads fail in 24 hours
# MAGIC - **Record Count**: Alert if daily volume deviates > 50% from average
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Troubleshooting
# MAGIC
# MAGIC ### Common Issues and Solutions
# MAGIC
# MAGIC #### 1. API Authentication Failures
# MAGIC **Symptoms**: 401 Unauthorized errors in logs
# MAGIC **Solutions**:
# MAGIC - Verify API credentials in Azure Key Vault
# MAGIC - Check if CTM account is active
# MAGIC - Validate secrets scope configuration
# MAGIC
# MAGIC #### 2. Snowflake Connection Issues
# MAGIC **Symptoms**: Connection timeout or authentication errors
# MAGIC **Solutions**:
# MAGIC - Verify private key format in Key Vault
# MAGIC - Check Snowflake account permissions
# MAGIC - Validate network connectivity
# MAGIC
# MAGIC #### 3. Azure Blob Storage Errors
# MAGIC **Symptoms**: Storage access denied or container not found
# MAGIC **Solutions**:
# MAGIC - Verify storage connection string
# MAGIC - Check container permissions
# MAGIC - Validate storage account access
# MAGIC
# MAGIC #### 4. Data Quality Issues
# MAGIC **Symptoms**: Duplicate records or missing data
# MAGIC **Solutions**:
# MAGIC - Run data validation notebook
# MAGIC - Check ingestion logs for errors
# MAGIC - Verify MERGE operation logic
# MAGIC
# MAGIC #### 5. Performance Issues
# MAGIC **Symptoms**: Long-running jobs or timeouts
# MAGIC **Solutions**:
# MAGIC - Increase cluster size
# MAGIC - Optimize chunk size for large datasets
# MAGIC - Review API rate limiting
# MAGIC
# MAGIC ### Diagnostic Queries
# MAGIC
# MAGIC #### Check Recent Job Status
# MAGIC ```sql
# MAGIC SELECT 
# MAGIC     INGESTION_TIMESTAMP,
# MAGIC     LOAD_TYPE,
# MAGIC     RECORDS_PROCESSED,
# MAGIC     STATUS,
# MAGIC     ERROR_MESSAGE
# MAGIC FROM CALL_TRACKING.CALL_TRACKINGINGESTIONLOGTEST
# MAGIC ORDER BY INGESTION_TIMESTAMP DESC
# MAGIC LIMIT 10;
# MAGIC ```
# MAGIC
# MAGIC #### Validate Data Integrity
# MAGIC ```sql
# MAGIC -- Check for nulls in key fields
# MAGIC SELECT COUNT(*) as null_count
# MAGIC FROM CALL_TRACKING.CALL_TRACKINGMETRICSTEST
# MAGIC WHERE ID IS NULL OR CALLED_AT IS NULL;
# MAGIC
# MAGIC -- Check date range coverage
# MAGIC SELECT 
# MAGIC     MIN(DATE(INGESTION_TIMESTAMP)) as earliest_date,
# MAGIC     MAX(DATE(INGESTION_TIMESTAMP)) as latest_date,
# MAGIC     COUNT(DISTINCT DATE(INGESTION_TIMESTAMP)) as days_with_data
# MAGIC FROM CALL_TRACKING.CALL_TRACKINGMETRICSTEST;
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Production Deployment
# MAGIC
# MAGIC ### Pre-Deployment Checklist
# MAGIC
# MAGIC #### Environment Setup
# MAGIC - [ ] Production Databricks workspace configured
# MAGIC - [ ] Production Azure Key Vault with all required secrets
# MAGIC - [ ] Production Snowflake database and schema created
# MAGIC - [ ] Production Azure Blob Storage container created
# MAGIC - [ ] Network connectivity validated between all components
# MAGIC
# MAGIC #### Security Configuration
# MAGIC - [ ] Service accounts created with minimal required permissions
# MAGIC - [ ] Private key authentication configured for Snowflake
# MAGIC - [ ] Secrets scope properly configured in Databricks
# MAGIC - [ ] Storage account access keys rotated
# MAGIC
# MAGIC #### Code Deployment
# MAGIC - [ ] All Python modules uploaded to production workspace
# MAGIC - [ ] All notebooks created and tested
# MAGIC - [ ] Job configurations reviewed and validated
# MAGIC - [ ] Monitoring and alerting configured
# MAGIC
# MAGIC ### Deployment Process
# MAGIC
# MAGIC #### 1. Infrastructure Setup
# MAGIC ```bash
# MAGIC # Create production secrets scope
# MAGIC databricks secrets create-scope --scope keyvault-scope-prod --scope-backend-type AZURE_KEYVAULT --resource-id <prod-key-vault-resource-id>
# MAGIC
# MAGIC # Verify secrets access
# MAGIC databricks secrets list --scope keyvault-scope-prod
# MAGIC ```
# MAGIC
# MAGIC #### 2. Code Deployment
# MAGIC - Upload all Python modules to `/CTM_Pipeline/`
# MAGIC - Create all notebooks in production workspace
# MAGIC - Update configuration parameters for production environment
# MAGIC
# MAGIC #### 3. Job Configuration
# MAGIC - Create production jobs with appropriate schedules
# MAGIC - Configure email notifications for production team
# MAGIC - Set up monitoring and alerting thresholds
# MAGIC
# MAGIC #### 4. Initial Data Load
# MAGIC - Run historical load job to populate production tables
# MAGIC - Validate data quality and completeness
# MAGIC - Enable automated scheduling
# MAGIC
# MAGIC ### Post-Deployment Validation
# MAGIC
# MAGIC #### 1. Data Validation
# MAGIC ```sql
# MAGIC -- Verify production data load
# MAGIC SELECT COUNT(*) as total_records FROM LANDING_PROD.CALL_TRACKING.CALL_TRACKINGMETRICSTEST;
# MAGIC
# MAGIC -- Check data freshness
# MAGIC SELECT MAX(INGESTION_TIMESTAMP) as latest_data FROM LANDING_PROD.CALL_TRACKING.CALL_TRACKINGMETRICSTEST;
# MAGIC ```
# MAGIC
# MAGIC #### 2. Job Validation
# MAGIC - Verify all jobs are scheduled and enabled
# MAGIC - Test manual job execution
# MAGIC - Confirm email notifications are working
# MAGIC
# MAGIC #### 3. Monitoring Setup
# MAGIC - Validate monitoring job execution
# MAGIC - Confirm alerting thresholds are appropriate
# MAGIC - Set up dashboard for executive reporting
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Maintenance Procedures
# MAGIC
# MAGIC ### Daily Maintenance
# MAGIC - Review job execution status
# MAGIC - Monitor data quality metrics
# MAGIC - Check for any error notifications
# MAGIC
# MAGIC ### Weekly Maintenance
# MAGIC - Review performance metrics
# MAGIC - Analyze data volume trends
# MAGIC - Update documentation as needed
# MAGIC
# MAGIC ### Monthly Maintenance
# MAGIC - Review and rotate credentials
# MAGIC - Analyze cost and performance optimization opportunities
# MAGIC - Update monitoring thresholds based on data patterns
# MAGIC
# MAGIC ### Quarterly Maintenance
# MAGIC - Review and update disaster recovery procedures
# MAGIC - Conduct security audit of all components
# MAGIC - Plan for capacity scaling based on data growth
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Support and Documentation
# MAGIC
# MAGIC ### Key Contacts
# MAGIC - **Data Engineering Team**: [email]
# MAGIC - **Databricks Support**: [support details]
# MAGIC - **Snowflake Support**: [support details]
# MAGIC - **CallTrackingMetrics Support**: [support details]
# MAGIC
# MAGIC ### Additional Resources
# MAGIC - **CallTrackingMetrics API Documentation**: [URL]
# MAGIC - **Databricks Documentation**: [URL]
# MAGIC - **Snowflake Documentation**: [URL]
# MAGIC - **Azure Documentation**: [URL]
# MAGIC
# MAGIC ### Change Management
# MAGIC - All changes must be tested in DEV environment first
# MAGIC - Production deployments require approval from data team lead
# MAGIC - All changes must be documented and communicated to stakeholders
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC *Last Updated: [Current Date]*
# MAGIC *Version: 1.0*
# MAGIC *Author: Data Engineering Team*
# MAGIC
# MAGIC