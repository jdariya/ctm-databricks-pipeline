# Databricks notebook source
# DBTITLE 1,list workspace scopes
dbutils.secrets.listScopes()

# COMMAND ----------

# DBTITLE 1,confirm secret can be retrieved

dbutils.secrets.get(scope="keyvault-scope", key="AzureWebJobsStorage")

# COMMAND ----------

# DBTITLE 1,print recently used blob
from azure_storage import AzureBlobStorage
from datetime import datetime
storage = AzureBlobStorage(secrets_scope="keyvault-scope", dbutils=dbutils)
date_to_test = datetime(2025, 6, 29) 
blobs = storage.list_blobs_for_date(date_to_test)

print(blobs)

# COMMAND ----------

# DBTITLE 1,write test df parquet file
import pandas as pd
from datetime import datetime

test_df = pd.DataFrame({
    "id": [1,2,3],
    "message": ["QA_TEST1","QA_TEST2","QA_TEST3"]})

qa_test_date = datetime(2025,6,30)
test_filename = "qa_test.parquet"

blob_path = storage.save_dataframe_to_blob(test_df, qa_test_date, test_filename)
print(f"saved to : {blob_path}")

# COMMAND ----------

# DBTITLE 1,delete temp qa file
storage.delete_blob(qa_test_date, test_filename)
