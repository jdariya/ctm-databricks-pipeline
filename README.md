# Databricks Ingestion Pipeline for Call Tracking Metrics

This repository contains a production-grade, resilient Databricks pipeline designed to ingest data from the CallTrackingMetrics (CTM) API, stage it in Azure Data Lake Storage (ADLS), and load it into a Snowflake data warehouse.

This project demonstrates a robust, observable, and maintainable approach to custom data ingestion, suitable for a managed services environment where reliability and operational transparency are paramount.

## Architecture Overview

The pipeline follows a modern data integration pattern, leveraging the strengths of each platform:

1.  **Databricks**: Provides the compute and orchestration layer for running the Python-based pipeline logic.
2.  **Azure Data Lake Storage (ADLS)**: Serves as a durable, low-cost staging area for raw data in Parquet format. This decouples the ingestion from the loading process, allowing for easy reprocessing.
3.  **Snowflake**: Acts as the final destination and analytical warehouse for the CTM data.

![Architecture Diagram](https://i.imgur.com/3g7z3Y1.png) *<p align="center">Conceptual architecture of the ingestion pipeline.</p>*

## Key Features

This pipeline was designed with operational excellence and a managed services mindset at its core.

### 1. Multi-Modal Orchestration

The pipeline is not a monolithic script but a flexible orchestration of three distinct run modes, managed by the `pipeline_orchestration.py` module:

*   **Daily Incremental Load**: The standard mode of operation, which efficiently fetches only the previous day's data.
*   **Historical Load**: A robust backfill mechanism that can process large date ranges in configurable chunks, with failure isolation for each chunk.
*   **Rehydration Load**: Allows for the safe reprocessing of specific date ranges to handle data corrections or upstream changes, using idempotent `MERGE` logic to prevent duplicates.

### 2. Resilient API Integration

The `api_connection.py` module provides a hardened client for the CTM API. It includes best practices for:

*   **Pagination**: Correctly handles the `next_page` links provided by the API to ensure complete data extraction.
*   **Authentication**: Securely retrieves API credentials from Databricks Secrets.
*   **Error Handling**: Implements retry logic with exponential backoff to handle transient API failures gracefully.

### 3. Idempotent Snowflake Loading

The `snowflake_integration.py` module ensures that data is loaded into Snowflake safely and without duplication. Every data load from ADLS into the final Snowflake table is performed using a `MERGE` statement, matching on a business key. This makes the entire loading process idempotent and safe to re-run.

### 4. Designed for Operations

The project includes clear documentation and configuration to make it easily manageable by an operations team:

*   **Implementation Guide**: The `docs/01_Implementation_Guide.py` notebook explains the setup, configuration, and validation workflow.
*   **Databricks Jobs**: The `jobs/` directory contains JSON configurations for scheduling the pipeline via Databricks Jobs for daily incremental loads and monthly rehydration tasks.
*   **Clear Modularization**: The code is broken down into logical, single-responsibility modules (`api_connection`, `data_extraction`, `azure_storage`, `snowflake_integration`), making it easy to understand, maintain, and extend.

## How to Use

1.  **Configure Secrets**: Set up a Databricks secret scope with the required credentials for the CTM API, Azure Storage, and Snowflake.
2.  **Deploy Notebooks**: Upload the Python notebooks to your Databricks workspace.
3.  **Set up Cluster**: Create a Databricks cluster with the necessary library dependencies (e.g., `requests`, `snowflake-connector-python`).
4.  **Configure Jobs**: Use the JSON files in the `jobs/` directory to create and schedule the pipeline runs in Databricks Jobs.
