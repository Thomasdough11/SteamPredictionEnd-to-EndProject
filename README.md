# Steam AAA vs. Indie Game Classifier

An end-to-end data pipeline and machine learning project that predicts whether a Steam game is **AAA** or **Indie** based on its metadata, pricing, review activity, and platform details — from raw API ingestion through to an interactive Power BI dashboard.

## Overview

This project covers the full lifecycle of a data science pipeline:

**API Ingestion → AWS S3 → Databricks ETL → ML Model (Google Colab) → Power BI Dashboard**

Game data was pulled from the SteamSpy and Steam Storefront APIs, staged in AWS S3, transformed through an automated Databricks ETL job, then used to train a tuned AdaBoost classifier. Results are visualized in an interactive Power BI dashboard.

## Architecture

```
SteamSpy API  ─┐
                ├─→  CSV  →  AWS S3 (raw)  →  Databricks ETL (scheduled job)  →  Transformed data
Steam Storefront API ─┘                                                              │
                                                                                      ▼
                                                                     Google Colab (model training)
                                                                                      │
                                                                                      ▼
                                                                          Power BI Dashboard
```

## Pipeline Stages

### 1. Data Ingestion (APIs)
Game data was pulled via the **SteamSpy API** and **Steam Storefront API**, capturing fields like pricing, review counts, genres, categories, platform availability, and ownership estimates.

### 2. Storage (AWS S3)
Raw data was exported to CSV and uploaded to an S3 bucket, serving as the landing zone before transformation.

### 3. ETL (Databricks)
Data was ingested from S3 into Databricks, where it was cleaned and transformed (handling missing values, standardizing categorical fields, deriving features like price/review categories). The full ingestion-to-transformation process was automated via a scheduled Databricks job.

### 4. Model Training (Google Colab)
The transformed dataset was downloaded from Databricks and used to train a classifier predicting **AAA vs. Indie** status.

- **Model:** AdaBoost Classifier, tuned via `GridSearchCV`
- **Class imbalance handling:** evaluated SMOTE oversampling and undersampling against the original class distribution (Indie outnumbers AAA ~6:1) before selecting the best-performing configuration
- **Features used:** `is_free`, `genres`, `categories`, `num_languages`, `platforms_count`, `publisher`, `owners_mid`, `price_category`, `review_category`, `release_year`, `release_month`
- **Top predictive features:** whether a game is tagged "Indie," publisher frequency, and release year

**Test set performance:**

| Metric | Score |
|---|---|
| Accuracy | 96.75% |
| Precision | 91.06% |
| Recall | 85.50% |
| F1 Score | 88.19% |
| ROC-AUC | 0.99 |

### 5. Dashboard (Power BI)
An interactive two-page dashboard was built on top of the model's test-set predictions:

- **Model Performance page** — KPI cards, confusion matrix, feature importance chart, ROC curve
- **Explore page** — AAA vs. Indie breakdowns by genre, price, and review score; top publishers; a filterable misclassified-games table; slicers for genre, publisher, and price range

## Repository Structure

```
steam-aaa-classifier/
├── api_ingestion/       # SteamSpy / Steam Storefront API pull scripts
├── aws_s3/              # boto3 upload/read scripts, bucket structure docs
├── databricks_etl/      # Exported ETL notebook source, job/cluster config
├── model/               # Google Colab notebook (model training + evaluation)
├── dashboard/           # Power BI theme file, dashboard screenshots
├── requirements.txt
└── README.md
```

## Tech Stack

**Data & Pipeline:** AWS S3, Databricks, ETL/ELT, REST APIs
**Modeling:** Python, scikit-learn, pandas, AdaBoost, XGBoost, Bagging, Random Forest, Gradient Boosting, Decision Tree
**Visualization:** Power BI
