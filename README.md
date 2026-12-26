# Healthcare Data Pipeline & Analytics Platform

An end-to-end healthcare data engineering and analytics project that extracts, cleans, transforms, models, and analyzes healthcare data using Python, PySpark, PostgreSQL, SQL, and Power BI.

## Project Overview

Healthcare organizations generate large amounts of data related to patients, hospitals, doctors, medical encounters, observations, medications, and diagnoses.

This project builds a data pipeline to process healthcare data through a Medallion Architecture (Bronze, Silver, and Gold), transform it into an analytical Star Schema, store it in PostgreSQL, and generate business insights through Power BI dashboards.

The goal is to organize healthcare data into a structured analytical system that supports patient analytics, hospital performance analysis, and healthcare decision-making.

## Project Architecture

![Healthcare Data Pipeline Architecture](images/healthcare_architecture.png)

## Technology Stack

Python  : Data extraction and pipeline development 
Pandas :  Data processing and manipulation 
PySpark :  Large-scale data cleaning and transformation 
PostgreSQL :  Analytical database 
SQL :  Business analysis and reporting views 
Power BI : Interactive dashboards and visualization 
Git & GitHub :  Version control and project management 

## Data Pipeline Architecture

The project follows Medallion Architecture with three processing layers.

### 1. Bronze Layer – Raw Data

- Extracts healthcare data from source APIs and CSV files.
- Stores ingested data in its original structure.
- Maintains raw data for further processing.

### 2. Silver Layer – Cleaned Data

- Uses PySpark for data cleaning and transformation.
- Standardizes column names and data formats.
- Handles missing values using missing-value flags.
- Identifies data quality issues.
- Stores cleaned datasets as CSV files.

### 3. Gold Layer – Business-Ready Data

- Implements a Star Schema data model.
- Creates four dimension tables and four fact tables.
- Generates surrogate keys for dimension tables.
- Establishes relationships between fact and dimension tables.
- Prepares structured data for analytical queries.

## Database & Business Analysis

- Loads Gold-layer datasets into PostgreSQL.
- Creates SQL views for business analysis.
- Performs analytical queries to identify healthcare trends and performance metrics.

## Power BI Dashboards

The processed data is connected to Power BI to create interactive healthcare analytics dashboards.

Key analytical areas include:

- Healthcare Overview
- Patient Analytics
- Medical Encounter Analysis
- Healthcare KPIs and Trends

## Project Structure

Healthcare_Data_Pipeline/
│
├── data/
│   ├── raw/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── src/
│   ├
│   │   
│   │
│   ├── bronze/
│   │   └── ingest.py
│   │
│   ├── silver/
│   │   └── silver_clean.py
|   |   └── util.py
│   │
│   └── gold/
│       └── dim.py
│       └── fact.py
|       └── validate.py
|
|
├── database/
│   └── postgres_loader.py
│
├── logs/
├── config/
├── main.py
├── inspect_gold.py
├── requirements.txt
└── README.md
```

## Key Features

- End-to-end healthcare data processing workflow.
- Medallion Architecture implementation.
- Distributed data processing using PySpark.
- Data cleaning and missing-value handling.
- Star Schema dimensional modeling.
- Surrogate key generation.
- PostgreSQL database integration.
- SQL-based business analysis.
- Interactive Power BI dashboards.

## Business Insights

The analytical system supports investigation of questions such as:

- How many patients are visiting hospitals?
- What are the monthly healthcare encounter trends?
- Which hospitals have the highest patient encounters?
- What is the average encounter cost?
- Which medical conditions are most common?
- How do healthcare services perform across different hospitals?

## Learning Outcomes

Through this project, I gained practical experience in:

- Building data engineering pipelines.
- Working with structured healthcare datasets.
- Using PySpark for data transformation.
- Implementing Medallion Architecture.
- Designing dimensional data models.
- Writing analytical SQL queries.
- Integrating PostgreSQL with Power BI.

## Future Enhancements

- Integrate AWS cloud services for data storage and processing.
- Implement Apache Airflow for workflow orchestration.
- Add automated data quality and validation checks.
- Improve pipeline monitoring and logging.

