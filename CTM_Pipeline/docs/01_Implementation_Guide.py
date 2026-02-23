# Databricks notebook source
# MAGIC %md
# MAGIC # CallTrackingMetrics to Snowflake Pipeline Implementation Guide
# MAGIC
# MAGIC ## Overview of Recent Updates
# MAGIC
# MAGIC This guide summarizes the recent updates and fixes to the CallTrackingMetrics to Snowflake pipeline, focusing on resolving the validation issues and implementing the latest API best practices.
# MAGIC
# MAGIC ### Key Fixes Implemented
# MAGIC
# MAGIC 1. **JSON Serialization Fix**: Resolved the issue with pandas Timestamp objects not being JSON serializable by creating a copy of the DataFrame without datetime columns before serialization.
# MAGIC
# MAGIC 2. **Added Missing Method**: Implemented the `extract_yesterday_data()` method in the `DataExtractor` class to support the validation workflow.
# MAGIC
# MAGIC 3. **Updated API Best Practices**: Ensured the pipeline follows the CTM API team's recommendations for pagination with next_page links and using the 'yesterday' filter for incremental loads.
# MAGIC
# MAGIC ## Implementation Steps
# MAGIC
# MAGIC ### 1. Update the Data Extraction Module
# MAGIC
# MAGIC Replace your existing `data_extraction.py` file with the updated version provided. This version includes:
# MAGIC
# MAGIC - The new `extract_yesterday_data()` method
# MAGIC - Fixed JSON serialization in the `normalize_calls_data()` method
# MAGIC - Comprehensive error handling and logging
# MAGIC
# MAGIC ### 2. Verify Secret Scope Configuration
# MAGIC
# MAGIC Ensure your Databricks Secret Scope is correctly configured:
# MAGIC
# MAGIC 1. Check that your scope name matches what's used in the Validation Notebook:
# MAGIC    ```python
# MAGIC    api_client = CTMApiClient(secrets_scope="keyvault-scope")
# MAGIC    data_extractor = DataExtractor(api_client=api_client, secrets_scope="keyvault-scope")
# MAGIC    ```
# MAGIC
# MAGIC 2. If your scope has a different name (e.g., "ctm-keyvault-scope"), update the references in the Validation Notebook.
# MAGIC
# MAGIC ### 3. Run the Validation Notebook
# MAGIC
# MAGIC After updating the code and verifying the secret scope:
# MAGIC
# MAGIC 1. Run the Validation Notebook to test all components
# MAGIC 2. Verify that the API connection test passes
# MAGIC 3. Verify that the data extraction test passes
# MAGIC 4. Check that Azure Storage and Snowflake integration tests run
# MAGIC
# MAGIC ### 4. Troubleshooting Common Issues
# MAGIC
# MAGIC If you encounter additional issues:
# MAGIC
# MAGIC #### Secret Scope Access Problems
# MAGIC - Verify that your Databricks cluster has access to the secret scope
# MAGIC - Check that all required secrets exist in your Key Vault
# MAGIC - Ensure the access policies in Key Vault allow your Databricks service principal to read secrets
# MAGIC
# MAGIC #### API Connection Issues
# MAGIC - Verify your API credentials in Key Vault
# MAGIC - Check network connectivity from your Databricks workspace to the CTM API
# MAGIC - Review API rate limits and adjust retry parameters if needed
# MAGIC
# MAGIC #### Data Format Issues
# MAGIC - If you see warnings about date format parsing, consider specifying an explicit format in the `pd.to_datetime()` call
# MAGIC - For any new fields added by the CTM API, the schema evolution in Snowflake should handle them automatically
# MAGIC
# MAGIC ## Next Steps
# MAGIC
# MAGIC After successful validation:
# MAGIC
# MAGIC 1. **Schedule Daily Incremental Load**: Set up a Databricks job to run the incremental load notebook daily at 1:00 AM ET
# MAGIC 2. **Monitor Initial Loads**: Closely monitor the first few days of operation to ensure data is flowing correctly
# MAGIC 3. **Set Up Alerts**: Configure alerts for job failures or data quality issues
# MAGIC 4. **Document Any Customizations**: Keep track of any customizations you make to the pipeline for future reference
# MAGIC
# MAGIC ## Support and Maintenance
# MAGIC
# MAGIC For ongoing maintenance:
# MAGIC
# MAGIC 1. **Regular Credential Rotation**: Update API credentials in Key Vault every 90 days
# MAGIC 2. **Schema Monitoring**: Periodically check for new fields added by the CTM API
# MAGIC 3. **Performance Optimization**: Monitor execution times and optimize as data volume grows
# MAGIC 4. **Dependency Updates**: Keep libraries and dependencies updated to ensure security and performance
# MAGIC
# MAGIC Remember that this pipeline is designed to be resilient and handle changes in the API structure through schema evolution in Snowflake.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC