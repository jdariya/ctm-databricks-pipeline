# Databricks notebook source
# MAGIC %md
# MAGIC # Local Development & Deployment Guide - VS Code on Mac
# MAGIC
# MAGIC This guide walks you through developing, testing locally, and deploying the Adaptive API authentication changes using VS Code on Mac with your ADO pipeline workflow.
# MAGIC
# MAGIC ## 🏗️ **Environment Setup**
# MAGIC
# MAGIC ### Development Environment:
# MAGIC - **Dev Function App**: `datalake-integration-function-app-dev`
# MAGIC - **Prod Function App**: `datalake-integration-function-app-prod`
# MAGIC - **Workflow**: `feature/branch_name` → `main` (dev) → `main` (prod)
# MAGIC
# MAGIC ## 📋 **Required Environment Variables**
# MAGIC
# MAGIC Based on your naming convention, you'll need to add these new variables:
# MAGIC
# MAGIC ### ✅ **Variables to ADD**
# MAGIC ```bash
# MAGIC # New Workday OAuth variables (following your naming convention)
# MAGIC WorkdayClientId = "MWU2YTFpMWMtOTMzOC00YjAwLTg4NzUtNzc5YzJiMGUwMTE3"
# MAGIC WorkdayClientSecret = "57928zcy7thphh0olmfoit6tokhgkdhonhcg01lldz6if825tndt4xjcg6fmvlyj7v3gbr2i3p1hcwu4lfr4hhy62ydhyenkhnn"
# MAGIC WorkdayRefreshToken = "8kookro9yzp7h5yna1y4p0kax1snzqrsfviq9sbjmk18yvsbb2akd821p81583yblcpjdw075agvi5jyw9bsayuxdks7broe6zk"
# MAGIC
# MAGIC # Optional configuration variables
# MAGIC WorkdayTenantBase = "https://wd5-services1.myhris_system.com"
# MAGIC AdaptiveApiUrl = "https://api.planning_systeminsights.com/api/v40"
# MAGIC EnableTokenCache = "true"
# MAGIC RequestTimeout = "30"
# MAGIC MaxRetries = "3"
# MAGIC ```
# MAGIC
# MAGIC ### 🗑️ **Variables to REMOVE** (after successful testing)
# MAGIC ```bash
# MAGIC AdaptiveUser    # Remove after new auth is working
# MAGIC AdaptivePW      # Remove after new auth is working
# MAGIC ```
# MAGIC
# MAGIC ## 🛠️ **Step 1: Local Development Setup**
# MAGIC
# MAGIC ### 1.1 Prerequisites on Mac
# MAGIC ```bash
# MAGIC # Install Python 3.10 (match Azure Function runtime)
# MAGIC brew install python@3.10
# MAGIC
# MAGIC # Install Azure Functions Core Tools
# MAGIC brew tap azure/functions
# MAGIC brew install azure-functions-core-tools@4
# MAGIC
# MAGIC # Install Azure CLI
# MAGIC brew install azure-cli
# MAGIC
# MAGIC # Login to Azure
# MAGIC az login
# MAGIC ```
# MAGIC
# MAGIC ### 1.2 Clone and Setup Repository
# MAGIC ```bash
# MAGIC # Clone your ADO repository
# MAGIC git clone https://dev.azure.com/your-org/your-project/_git/your-repo
# MAGIC cd your-repo
# MAGIC
# MAGIC # Create feature branch
# MAGIC git checkout -b feature/planning_system-oauth-auth
# MAGIC
# MAGIC # Create Python virtual environment
# MAGIC python3.10 -m venv .venv
# MAGIC source .venv/bin/activate
# MAGIC
# MAGIC # Install dependencies
# MAGIC pip install -r requirements.txt
# MAGIC ```
# MAGIC
# MAGIC ### 1.3 VS Code Setup
# MAGIC ```bash
# MAGIC # Open in VS Code
# MAGIC code .
# MAGIC
# MAGIC # Install recommended extensions:
# MAGIC # - Python
# MAGIC # - Azure Functions
# MAGIC # - Azure Account
# MAGIC ```
# MAGIC
# MAGIC ## 🔧 **Step 2: Update Configuration Module**
# MAGIC
# MAGIC ### 2.1 Update `planning_system_api_connection.py`
# MAGIC Update the configuration class to match your naming convention:
# MAGIC
# MAGIC ```python
# MAGIC class AdaptiveAPIConfig:
# MAGIC     def __init__(self):
# MAGIC         # Update environment variable names to match your convention
# MAGIC         self.hris_system_client_id = self._get_required_env("WorkdayClientId")
# MAGIC         self.hris_system_client_secret = self._get_required_env("WorkdayClientSecret") 
# MAGIC         self.hris_system_refresh_token = self._get_required_env("WorkdayRefreshToken")
# MAGIC         self.hris_system_tenant_base = self._get_env_with_default(
# MAGIC             "WorkdayTenantBase", 
# MAGIC             "https://wd5-services1.myhris_system.com"
# MAGIC         )
# MAGIC         self.planning_system_api_url = self._get_env_with_default(
# MAGIC             "AdaptiveApiUrl",
# MAGIC             "https://api.planning_systeminsights.com/api/v40"
# MAGIC         )
# MAGIC         # ... rest of configuration
# MAGIC ```
# MAGIC
# MAGIC ### 2.2 Create Local Settings File
# MAGIC Create `local.settings.json` in your project root:
# MAGIC
# MAGIC ```json
# MAGIC {
# MAGIC   "IsEncrypted": false,
# MAGIC   "Values": {
# MAGIC     "AzureWebJobsStorage": "UseDevelopmentStorage=true",
# MAGIC     "FUNCTIONS_WORKER_RUNTIME": "python",
# MAGIC     
# MAGIC     "WorkdayClientId": "MWU2YTFpMWMtOTMzOC00YjAwLTg4NzUtNzc5YzJiMGUwMTE3",
# MAGIC     "WorkdayClientSecret": "57928zcy7thphh0olmfoit6tokhgkdhonhcg01lldz6if825tndt4xjcg6fmvlyj7v3gbr2i3p1hcwu4lfr4hhy62ydhyenkhnn",
# MAGIC     "WorkdayRefreshToken": "8kookro9yzp7h5yna1y4p0kax1snzqrsfviq9sbjmk18yvsbb2akd821p81583yblcpjdw075agvi5jyw9bsayuxdks7broe6zk",
# MAGIC     
# MAGIC     "WorkdayTenantBase": "https://wd5-services1.myhris_system.com",
# MAGIC     "AdaptiveApiUrl": "https://api.planning_systeminsights.com/api/v40",
# MAGIC     "EnableTokenCache": "true",
# MAGIC     
# MAGIC     "KEY_VAULT_URL": "your-dev-key-vault-url",
# MAGIC     "SnowflakeConfigWarehouse": "your-dev-warehouse",
# MAGIC     "SnowflakeConfigDB": "your-dev-database",
# MAGIC     "SnowflakeStageName": "your-dev-stage"
# MAGIC   }
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC **⚠️ Important**: Add `local.settings.json` to `.gitignore` to avoid committing secrets!
# MAGIC
# MAGIC ## 🧪 **Step 3: Local Testing**
# MAGIC
# MAGIC ### 3.1 Run Unit Tests
# MAGIC ```bash
# MAGIC # Install test dependencies
# MAGIC pip install pytest pytest-mock requests-mock
# MAGIC
# MAGIC # Run unit tests
# MAGIC python -m pytest test_planning_system_auth.py -v
# MAGIC
# MAGIC # Run integration tests
# MAGIC python integration_test_example.py
# MAGIC ```
# MAGIC
# MAGIC ### 3.2 Test Function Locally
# MAGIC ```bash
# MAGIC # Start Azure Functions runtime locally
# MAGIC func start
# MAGIC
# MAGIC # In another terminal, trigger your function
# MAGIC curl -X POST "http://localhost:7071/admin/functions/runAdaptiveBudgets" \
# MAGIC   -H "Content-Type: application/json" \
# MAGIC   -d '{}'
# MAGIC ```
# MAGIC
# MAGIC ### 3.3 Test Connection Only
# MAGIC Create a simple test script `test_connection.py`:
# MAGIC
# MAGIC ```python
# MAGIC import os
# MAGIC import sys
# MAGIC sys.path.append('.')
# MAGIC
# MAGIC from planning_system_api_connection import validate_connection_config, test_planning_system_connection
# MAGIC
# MAGIC def test_local_connection():
# MAGIC     print("Testing Adaptive API connection...")
# MAGIC     
# MAGIC     # Test configuration
# MAGIC     config_result = validate_connection_config()
# MAGIC     print(f"Config validation: {config_result}")
# MAGIC     
# MAGIC     # Test actual connection
# MAGIC     connection_result = test_planning_system_connection()
# MAGIC     print(f"Connection test: {'SUCCESS' if connection_result else 'FAILED'}")
# MAGIC
# MAGIC if __name__ == "__main__":
# MAGIC     test_local_connection()
# MAGIC ```
# MAGIC
# MAGIC Run it:
# MAGIC ```bash
# MAGIC python test_connection.py
# MAGIC ```
# MAGIC
# MAGIC ## 📤 **Step 4: Commit and Push Changes**
# MAGIC
# MAGIC ### 4.1 Stage and Commit Changes
# MAGIC ```bash
# MAGIC # Add files to git
# MAGIC git add .
# MAGIC git add planning_system_api_connection.py
# MAGIC git add planning_system_budgets.py  # your updated version
# MAGIC git add requirements.txt
# MAGIC git add test_planning_system_auth.py
# MAGIC git add integration_test_example.py
# MAGIC
# MAGIC # Commit changes
# MAGIC git commit -m "feat: implement OAuth authentication for Adaptive API
# MAGIC
# MAGIC - Add planning_system_api_connection.py module with 3-step OAuth flow
# MAGIC - Update planning_system_budgets.py to use new authentication
# MAGIC - Add comprehensive unit and integration tests
# MAGIC - Update requirements.txt with new dependencies
# MAGIC - Replace username/password auth with secure token-based auth"
# MAGIC ```
# MAGIC
# MAGIC ### 4.2 Push Feature Branch
# MAGIC ```bash
# MAGIC # Push feature branch to ADO
# MAGIC git push origin feature/planning_system-oauth-auth
# MAGIC ```
# MAGIC
# MAGIC ## 🔄 **Step 5: Create Pull Request to Dev**
# MAGIC
# MAGIC ### 5.1 Create Pull Request in ADO
# MAGIC 1. Go to Azure DevOps → Repos → Pull Requests
# MAGIC 2. Click **New Pull Request**
# MAGIC 3. **Source**: `feature/planning_system-oauth-auth`
# MAGIC 4. **Target**: `main` (this will deploy to dev)
# MAGIC 5. **Title**: "Implement OAuth Authentication for Adaptive API"
# MAGIC 6. **Description**:
# MAGIC ```markdown
# MAGIC ## Changes
# MAGIC - ✅ Implemented 3-step OAuth authentication flow
# MAGIC - ✅ Added planning_system_api_connection.py module
# MAGIC - ✅ Updated planning_system_budgets.py to use new authentication
# MAGIC - ✅ Added comprehensive unit and integration tests
# MAGIC - ✅ Updated environment variable requirements
# MAGIC
# MAGIC ## Testing
# MAGIC - ✅ Unit tests pass locally
# MAGIC - ✅ Integration tests pass with mocked responses
# MAGIC - ✅ Local function testing successful
# MAGIC
# MAGIC ## Environment Variables Required
# MAGIC New variables needed in both dev and prod:
# MAGIC - WorkdayClientId
# MAGIC - WorkdayClientSecret  
# MAGIC - WorkdayRefreshToken
# MAGIC
# MAGIC ## Rollback Plan
# MAGIC - Revert to previous planning_system_budgets.py
# MAGIC - Remove new environment variables
# MAGIC - Restore AdaptiveUser/AdaptivePW variables
# MAGIC ```
# MAGIC
# MAGIC ### 5.2 Add Environment Variables to Dev Function App
# MAGIC Before merging, add the required variables to dev:
# MAGIC
# MAGIC ```bash
# MAGIC # Add to dev function app
# MAGIC az functionapp config appsettings set \
# MAGIC   --resource-group rg-dataplatform-dev-eastus \
# MAGIC   --name datalake-integration-function-app-dev \
# MAGIC   --settings \
# MAGIC   WorkdayClientId="MWU2YTFpMWMtOTMzOC00YjAwLTg4NzUtNzc5YzJiMGUwMTE3" \
# MAGIC   WorkdayClientSecret="57928zcy7thphh0olmfoit6tokhgkdhonhcg01lldz6if825tndt4xjcg6fmvlyj7v3gbr2i3p1hcwu4lfr4hhy62ydhyenkhnn" \
# MAGIC   WorkdayRefreshToken="8kookro9yzp7h5yna1y4p0kax1snzqrsfviq9sbjmk18yvsbb2akd821p81583yblcpjdw075agvi5jyw9bsayuxdks7broe6zk" \
# MAGIC   EnableTokenCache="true"
# MAGIC ```
# MAGIC
# MAGIC ## 🧪 **Step 6: Test in Dev Environment**
# MAGIC
# MAGIC ### 6.1 Merge PR to Deploy to Dev
# MAGIC 1. Get PR approval
# MAGIC 2. Complete the merge to `main`
# MAGIC 3. Wait for ADO pipeline to deploy to dev
# MAGIC
# MAGIC ### 6.2 Monitor Dev Deployment
# MAGIC ```bash
# MAGIC # Watch dev function logs
# MAGIC az functionapp log tail \
# MAGIC   --resource-group rg-dataplatform-dev-eastus \
# MAGIC   --name datalake-integration-function-app-dev
# MAGIC ```
# MAGIC
# MAGIC ### 6.3 Test Dev Function
# MAGIC ```bash
# MAGIC # Trigger the function in dev
# MAGIC curl -X POST "https://datalake-integration-function-app-dev.azurewebsites.net/admin/functions/runAdaptiveBudgets" \
# MAGIC   -H "Content-Type: application/json" \
# MAGIC   -d '{}'
# MAGIC ```
# MAGIC
# MAGIC ### 6.4 Verify Success in Dev
# MAGIC Look for these log messages:
# MAGIC ```
# MAGIC ✅ "Adaptive API connection configuration validated successfully"
# MAGIC ✅ "Successfully obtained Workday access token"  
# MAGIC ✅ "Successfully obtained Adaptive API token"
# MAGIC ✅ "HTTP request successful: {'domain': 'api.planning_systeminsights.com', 'status_code': 200}"
# MAGIC ✅ "All planning_system budget versions processed successfully"
# MAGIC ```
# MAGIC
# MAGIC ## 🚀 **Step 7: Deploy to Production**
# MAGIC
# MAGIC ### 7.1 Create Production PR
# MAGIC Once dev testing is successful:
# MAGIC
# MAGIC 1. Create new PR in ADO
# MAGIC 2. **Source**: `main` (dev branch)
# MAGIC 3. **Target**: `main` (prod branch) or your prod deployment branch
# MAGIC 4. **Title**: "Deploy OAuth Authentication to Production"
# MAGIC
# MAGIC ### 7.2 Add Environment Variables to Prod
# MAGIC ```bash
# MAGIC # Add to prod function app
# MAGIC az functionapp config appsettings set \
# MAGIC   --resource-group rg-dataplatform-prod-eastus \
# MAGIC   --name datalake-integration-function-app-prod \
# MAGIC   --settings \
# MAGIC   WorkdayClientId="MWU2YTFpMWMtOTMzOC00YjAwLTg4NzUtNzc5YzJiMGUwMTE3" \
# MAGIC   WorkdayClientSecret="57928zcy7thphh0olmfoit6tokhgkdhonhcg01lldz6if825tndt4xjcg6fmvlyj7v3gbr2i3p1hcwu4lfr4hhy62ydhyenkhnn" \
# MAGIC   WorkdayRefreshToken="8kookro9yzp7h5yna1y4p0kax1snzqrsfviq9sbjmk18yvsbb2akd821p81583yblcpjdw075agvi5jyw9bsayuxdks7broe6zk" \
# MAGIC   EnableTokenCache="true"
# MAGIC ```
# MAGIC
# MAGIC ### 7.3 Deploy and Monitor Production
# MAGIC 1. Merge production PR
# MAGIC 2. Monitor deployment pipeline
# MAGIC 3. Watch production logs
# MAGIC 4. Verify successful execution
# MAGIC
# MAGIC ## 🔍 **Troubleshooting**
# MAGIC
# MAGIC ### Common Issues:
# MAGIC
# MAGIC 1. **"Required environment variable not set"**
# MAGIC    - Check variable names match your convention
# MAGIC    - Verify variables are set in Function App settings
# MAGIC
# MAGIC 2. **"Workday OAuth request failed"**
# MAGIC    - Verify client credentials are correct
# MAGIC    - Check if refresh token has expired
# MAGIC
# MAGIC 3. **Local testing issues**
# MAGIC    - Ensure `local.settings.json` has correct values
# MAGIC    - Check Python version matches (3.10)
# MAGIC    - Verify virtual environment is activated
# MAGIC
# MAGIC ### Debug Commands:
# MAGIC ```bash
# MAGIC # Check function app settings
# MAGIC az functionapp config appsettings list \
# MAGIC   --resource-group rg-dataplatform-dev-eastus \
# MAGIC   --name datalake-integration-function-app-dev
# MAGIC
# MAGIC # View function logs
# MAGIC az functionapp log tail \
# MAGIC   --resource-group rg-dataplatform-dev-eastus \
# MAGIC   --name datalake-integration-function-app-dev
# MAGIC ```
# MAGIC
# MAGIC ## ✅ **Success Criteria**
# MAGIC
# MAGIC Your deployment is successful when:
# MAGIC - ✅ Local tests pass
# MAGIC - ✅ Dev deployment completes without errors
# MAGIC - ✅ Dev function executes successfully with new auth
# MAGIC - ✅ Production deployment completes without errors  
# MAGIC - ✅ Production function processes all budget versions
# MAGIC - ✅ Data loads correctly into Snowflake
# MAGIC - ✅ No authentication errors in logs
# MAGIC
# MAGIC ## 🧹 **Post-Deployment Cleanup**
# MAGIC
# MAGIC After successful production deployment:
# MAGIC
# MAGIC ```bash
# MAGIC # Remove old authentication variables
# MAGIC az functionapp config appsettings delete \
# MAGIC   --resource-group rg-dataplatform-prod-eastus \
# MAGIC   --name datalake-integration-function-app-prod \
# MAGIC   --setting-names AdaptiveUser AdaptivePW
# MAGIC
# MAGIC az functionapp config appsettings delete \
# MAGIC   --resource-group rg-dataplatform-dev-eastus \
# MAGIC   --name datalake-integration-function-app-dev \
# MAGIC   --setting-names AdaptiveUser AdaptivePW
# MAGIC ```
# MAGIC
# MAGIC This workflow ensures thorough testing at each stage before production deployment!
# MAGIC
# MAGIC
# MAGIC
# MAGIC