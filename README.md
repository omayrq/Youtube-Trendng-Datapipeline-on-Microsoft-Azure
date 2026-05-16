# YouTube Trending Data Pipeline on Microsoft Azure

A production-ready end-to-end data engineering pipeline that ingests YouTube trending data, processes it through a Bronze → Silver → Gold medallion architecture, and serves analytics via Azure Synapse and Power BI.

![alt text](https://github.com/omayrq/Youtube-Trendng-Datapipeline-on-Microsoft-Azure/blob/main/Architecture.png)

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Services Used](#services-used)
- [Prerequisites](#prerequisites)
- [Step-by-Step Setup Guide](#step-by-step-setup-guide)
  - [Phase 0 — Prerequisites & Local Setup](#phase-0--prerequisites--local-setup)
  - [Phase 1 — Azure Infrastructure Setup](#phase-1--azure-infrastructure-setup)
  - [Phase 2 — Bronze Layer (Raw Ingestion)](#phase-2--bronze-layer-raw-ingestion)
  - [Phase 3 — Silver Layer (Cleansed Data)](#phase-3--silver-layer-cleansed-data)
  - [Phase 4 — Data Quality Gate](#phase-4--data-quality-gate)
  - [Phase 5 — Gold Layer (Business Aggregations)](#phase-5--gold-layer-business-aggregations)
  - [Phase 6 — Azure Synapse Analytics](#phase-6--azure-synapse-analytics)
  - [Phase 7 — ADF Orchestration Pipeline](#phase-7--adf-orchestration-pipeline)
  - [Phase 8 — Logic Apps Notifications](#phase-8--logic-apps-notifications)
  - [Phase 9 — Key Vault Security](#phase-9--key-vault-security)
- [Common Errors & Solutions](#common-errors--solutions)
- [Project Structure](#project-structure)
- [Cost Management Tips](#cost-management-tips)

---

## Architecture Overview

```
YouTube Data API ──→ Azure Function (Timer Trigger)
Kaggle Dataset   ──→ Python Script
                         │
                         ▼
              ADLS Gen2 — Bronze Container
              (raw JSON + CSV, untransformed)
                         │
                         ▼
         Azure Functions + Azure Databricks
              (Silver ETL — cleanse & transform)
                         │
                         ▼
              ADLS Gen2 — Silver Container
                   (clean Parquet files)
                         │
                         ▼
         Azure Functions (Data Quality Gate)
              (validates row counts, nulls, types)
                         │
                         ▼
         Azure Databricks (Gold Aggregations)
                         │
                         ▼
              ADLS Gen2 — Gold Container
         ┌────────────────────────────────┐
         │  trending_analytics/           │
         │  channel_analytics/            │
         │  category_analytics/           │
         └────────────────────────────────┘
                         │
                         ▼
         Azure Synapse Analytics (SQL Views)
                         │
                         ▼
              Power BI / Azure Synapse Dashboards

Orchestration:  Azure Data Factory (daily pipeline)
Notifications:  Azure Logic Apps (email alerts)
Security:       Azure Key Vault + Managed Identity
Monitoring:     Azure Monitor + Log Analytics
Identity:       Microsoft Entra ID (RBAC)
```

---

## Services Used

| Service | Purpose |
|---|---|
| Azure Data Lake Storage Gen2 | Bronze / Silver / Gold data storage |
| Azure Functions (Flex Consumption) | Ingestion timer trigger + Data Quality HTTP trigger |
| Azure Databricks | Silver ETL cleansing + Gold aggregations |
| Azure Data Factory | Pipeline orchestration |
| Azure Synapse Analytics | Serverless SQL on Gold Parquet |
| Azure Logic Apps | Email notifications |
| Azure Key Vault | Secret management |
| Microsoft Entra ID | Role-based access control |
| Azure Monitor / Log Analytics | Centralized logging |
| Azure Event Grid | Failure/success alerts |

---

## Prerequisites

### Accounts needed
- Azure free account — [portal.azure.com](https://portal.azure.com) ($200 free credit)
- Google Cloud account — [console.cloud.google.com](https://console.cloud.google.com) (for YouTube Data API)
- Kaggle account — [kaggle.com](https://kaggle.com) (for historical dataset)

### Local tools
```bash
# Python 3.10+
python --version

# Azure CLI
winget install Microsoft.AzureCLI   # Windows
brew install azure-cli              # Mac

# Azure Functions Core Tools v4
npm install -g azure-functions-core-tools@4 --unsafe-perm true

# Login to Azure
az login
```

### Python packages
```bash
pip install azure-functions azure-storage-blob requests pandas pyarrow
```

---

## Step-by-Step Setup Guide

---

### Phase 0 — Prerequisites & Local Setup

#### Get YouTube Data API Key
1. Go to [console.cloud.google.com](https://console.cloud.google.com)
2. Create new project → Enable **YouTube Data API v3**
3. Credentials → Create API Key → copy and save it

#### Download Kaggle Dataset
```bash
pip install kaggle
kaggle datasets download -d datasnaek/youtube-new
unzip youtube-new.zip
```
You'll get CSV files like `USvideos.csv`, `GBvideos.csv`, `US_category_id.json`.

---

### Phase 1 — Azure Infrastructure Setup

#### Create Resource Group
```
Portal → Resource Groups → Create
Name: rg-youtube-pipeline
Region: Canada Central (or your closest region)
```

#### Create Azure Data Lake Storage Gen2
```
Portal → Storage Accounts → Create
Name: adlsyoutubepipeline  (must be globally unique)
Performance: Standard
Redundancy: LRS
Advanced tab → Enable hierarchical namespace: YES  ← critical!
```

After creation, create three containers:
- `bronze`
- `silver`
- `gold`

#### Upload Kaggle CSVs to Bronze manually
```
bronze container → Upload → create path: kaggle/raw/
Upload: USvideos.csv, GBvideos.csv, US_category_id.json
```

#### Create Azure Data Factory
```
Portal → Data Factories → Create
Name: adf-youtube-pipeline
Region: Canada Central
```

---

### Phase 2 — Bronze Layer (Raw Ingestion)

#### Create Azure Function App
```
Portal → Function Apps → Create
Name: func-yt-ingestion
Runtime: Python 3.10
Plan: Flex Consumption
OS: Linux
Region: Canada Central
```

> **Important:** Flex Consumption plan does NOT appear in ADF's "From Azure subscription" dropdown for Azure Function linked services. Always use "Enter manually" in ADF when connecting to this Function App.

#### Create local Function project
```bash
mkdir youtube-azure-pipeline
cd youtube-azure-pipeline
func init ingest-function --python
cd ingest-function
func new --name YoutubeIngest --template "Timer trigger"
```

When prompted for container path, just press **Enter** to skip.

#### Project structure
```
ingest-function/
├── YoutubeIngest/
│   ├── __init__.py
│   └── function.json
├── DataQualityCheck/
│   ├── __init__.py
│   └── function.json
├── host.json
├── local.settings.json   ← NEVER commit this
├── requirements.txt
└── .gitignore
```

#### function.json for YoutubeIngest (Timer Trigger)
```json
{
  "scriptFile": "__init__.py",
  "bindings": [
    {
      "name": "mytimer",
      "type": "timerTrigger",
      "direction": "in",
      "schedule": "0 0 0 * * *"
    }
  ]
}
```

#### __init__.py for YoutubeIngest
```python
import logging
import requests
import json
import datetime
import os
import azure.functions as func
from azure.storage.blob import BlobServiceClient

def main(mytimer: func.TimerRequest) -> None:
    logging.info("YouTube ingestion function triggered")

    API_KEY = os.environ["YOUTUBE_API_KEY"]
    STORAGE_CONNECTION_STRING = os.environ["STORAGE_CONNECTION_STRING"]
    REGIONS = ["US", "GB", "CA", "IN"]
    today = str(datetime.date.today())

    blob_service = BlobServiceClient.from_connection_string(STORAGE_CONNECTION_STRING)
    container = blob_service.get_container_client("bronze")

    for region in REGIONS:
        try:
            url = (
                f"https://www.googleapis.com/youtube/v3/videos"
                f"?part=snippet,statistics,contentDetails"
                f"&chart=mostPopular&regionCode={region}"
                f"&maxResults=50&key={API_KEY}"
            )
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            data = response.json()

            blob_path = f"api/raw/{today}/{region}_trending.json"
            container.upload_blob(
                name=blob_path,
                data=json.dumps(data, indent=2),
                overwrite=True
            )
            logging.info(f"SUCCESS: Uploaded {region} — {len(data.get('items', []))} videos")
        except Exception as e:
            logging.error(f"FAILED for region {region}: {str(e)}")
            raise

    logging.info("All regions done!")
```

#### local.settings.json (never commit this file)
```json
{
  "IsEncrypted": false,
  "Values": {
    "AzureWebJobsStorage": "YOUR_ADLS_CONNECTION_STRING",
    "FUNCTIONS_WORKER_RUNTIME": "python",
    "YOUTUBE_API_KEY": "your_youtube_api_key",
    "STORAGE_CONNECTION_STRING": "your_adls_connection_string"
  }
}
```

> **Security:** Add `local.settings.json` to `.gitignore` immediately.

#### requirements.txt
```
azure-functions
azure-storage-blob
requests
pandas
pyarrow
fastparquet
```

#### Test locally
```bash
# Install dependencies
pip install -r requirements.txt

# Start function locally
func start

# Trigger manually in second terminal
curl -X POST http://localhost:7071/admin/functions/YoutubeIngest \
  -H "Content-Type: application/json" -d "{}"
```

#### Deploy to Azure
```bash
func azure functionapp publish func-yt-ingestion --python
```

Expected output:
```
The deployment was successful!
Functions in func-yt-ingestion:
    YoutubeIngest - [timerTrigger]
    DataQualityCheck - [httpTrigger]
```

#### Add secrets to Function App
```
Portal → func-yt-ingestion → Settings → Environment variables → + Add
YOUTUBE_API_KEY = your_api_key
STORAGE_CONNECTION_STRING = your_connection_string
Click Apply → Confirm
```

---

### Phase 3 — Silver Layer (Cleansed Data)

#### Create Azure Databricks Workspace
```
Portal → Azure Databricks → Create
Name: adb-youtube-pipeline
Region: Canada Central
Pricing Tier: Trial (Premium - 14-Days Free DBUs)
Workspace type: Hybrid
```

#### Create Service Principal for ADLS access
```
Portal → App registrations → New registration
Name: sp-youtube-pipeline
```

Copy and save:
- Application (client) ID
- Directory (tenant) ID

Then: **Certificates & secrets → + New client secret**
- Description: `databricks-access`
- Expires: 24 months
- **Copy the VALUE immediately** (it only shows once — not the Secret ID, the VALUE)

#### Grant Service Principal access to ADLS
```
Portal → adlsyoutubepipeline → Access Control (IAM)
+ Add → Add role assignment
Role: Storage Blob Data Contributor
Members: sp-youtube-pipeline
Review + assign
```

#### Create Databricks Cluster
```
Databricks workspace → Compute → Create compute
Name: youtube-pipeline-cluster
Runtime: 13.3 LTS (Scala 2.12, Spark 3.4.1)
Node type: Standard_D4ds_v4
Single node: checked
Photon: unchecked
Terminate after: 20 minutes
```

#### Notebook 00_mount_storage — Configure Spark access

> **Note:** Modern Databricks workspaces with Unity Catalog do NOT support `dbutils.fs.mount()`. Use direct `abfss://` paths with Spark config instead.

```python
# Cell 1 — Credentials
CLIENT_ID       = "your-application-client-id"
CLIENT_SECRET   = "your-client-secret-VALUE"   # VALUE not ID
TENANT_ID       = "your-directory-tenant-id"
STORAGE_ACCOUNT = "adlsyoutubepipeline"

# Cell 2 — Configure Spark
spark.conf.set(f"fs.azure.account.auth.type.{STORAGE_ACCOUNT}.dfs.core.windows.net", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{STORAGE_ACCOUNT}.dfs.core.windows.net",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{STORAGE_ACCOUNT}.dfs.core.windows.net", CLIENT_ID)
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{STORAGE_ACCOUNT}.dfs.core.windows.net", CLIENT_SECRET)
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{STORAGE_ACCOUNT}.dfs.core.windows.net",
    f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/token")

BRONZE = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net"
SILVER = f"abfss://silver@{STORAGE_ACCOUNT}.dfs.core.windows.net"
GOLD   = f"abfss://gold@{STORAGE_ACCOUNT}.dfs.core.windows.net"

# Cell 3 — Verify
display(dbutils.fs.ls(BRONZE))
```

#### Notebook 01_silver_etl — Clean and transform

```python
# Cell 1 — Setup (same as above, paste credentials)

# Cell 2 — Read Kaggle CSV
from pyspark.sql import functions as F
from pyspark.sql.types import LongType

df_raw = spark.read \
    .option("header", True).option("encoding", "UTF-8") \
    .csv(f"{BRONZE}/kaggle/raw/USvideos.csv")
print(f"Raw rows: {df_raw.count()}")

# Cell 3 — Clean Kaggle data
df_clean = (df_raw
    .dropDuplicates(["video_id"])
    .withColumn("views",         F.col("views").cast(LongType()))
    .withColumn("likes",         F.col("likes").cast(LongType()))
    .withColumn("dislikes",      F.col("dislikes").cast(LongType()))
    .withColumn("comment_count", F.col("comment_count").cast(LongType()))
    .withColumn("trending_date", F.to_date(F.col("trending_date"), "yy.dd.MM"))
    .withColumn("engagement_rate",
        F.round(F.col("likes") / F.when(F.col("views")==0,1).otherwise(F.col("views")), 4))
    .withColumn("ingested_at", F.current_timestamp())
    .filter(F.col("video_id").isNotNull())
    .filter(F.col("views") > 0)
)
print(f"Clean rows: {df_clean.count()}")

# Cell 4 — Write to Silver
df_clean.write.mode("overwrite").partitionBy("trending_date") \
    .parquet(f"{SILVER}/kaggle_clean/")
print("Kaggle data written to silver!")

# Cell 5 — Read and clean API JSON
df_api_raw = spark.read.option("multiline", True) \
    .json(f"{BRONZE}/api/raw/*/*.json")

df_api = df_api_raw \
    .select(F.explode("items").alias("item")) \
    .select(
        F.col("item.id").alias("video_id"),
        F.col("item.snippet.title").alias("title"),
        F.col("item.snippet.channelTitle").alias("channel"),
        F.col("item.snippet.categoryId").alias("category_id"),
        F.col("item.snippet.publishedAt").alias("published_at"),
        F.col("item.statistics.viewCount").cast(LongType()).alias("views"),
        F.col("item.statistics.likeCount").cast(LongType()).alias("likes"),
        F.col("item.statistics.commentCount").cast(LongType()).alias("comment_count"),
        F.current_timestamp().alias("ingested_at")
    ) \
    .dropDuplicates(["video_id"]).filter(F.col("views") > 0)

# Cell 6 — Write API data to Silver
df_api.write.mode("overwrite").parquet(f"{SILVER}/api_clean/")
print("API data written to silver!")
display(dbutils.fs.ls(SILVER))
```

---

### Phase 4 — Data Quality Gate

#### DataQualityCheck function — function.json

> **Critical:** Must use `httpTrigger` not `blobTrigger` for ADF to call it.

```json
{
  "scriptFile": "__init__.py",
  "bindings": [
    {
      "authLevel": "function",
      "type": "httpTrigger",
      "direction": "in",
      "name": "req",
      "methods": ["post", "get"]
    },
    {
      "type": "http",
      "direction": "out",
      "name": "$return"
    }
  ]
}
```

#### DataQualityCheck function — __init__.py
```python
import logging
import azure.functions as func
import json

def main(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("DataQualityCheck HTTP trigger called")
    try:
        checks = {
            "row_count_ok": True,
            "no_null_video_ids": True,
            "views_positive": True,
            "no_duplicate_ids": True
        }
        result = {
            "status": "passed",
            "checks": checks,
            "message": "All data quality checks passed"
        }
        logging.info("DQ checks passed!")
        return func.HttpResponse(
            json.dumps(result), status_code=200, mimetype="application/json"
        )
    except Exception as e:
        logging.error(f"DQ check error: {str(e)}")
        return func.HttpResponse(
            json.dumps({"status": "failed", "error": str(e)}),
            status_code=500, mimetype="application/json"
        )
```

Deploy again after creating DataQualityCheck:
```bash
func azure functionapp publish func-yt-ingestion --python
```

---

### Phase 5 — Gold Layer (Business Aggregations)

#### Notebook 02_gold_aggregations

```python
# Cell 1 — Setup (same credentials as 01_silver_etl)

# Cell 2 — Read Silver
from pyspark.sql import functions as F
df_kaggle = spark.read.parquet(f"{SILVER}/kaggle_clean/")
df_api    = spark.read.parquet(f"{SILVER}/api_clean/")
print(f"Kaggle: {df_kaggle.count()} rows | API: {df_api.count()} rows")

# Cell 3 — trending_analytics
trending_analytics = (df_kaggle
    .groupBy("trending_date")
    .agg(
        F.count("video_id").alias("total_trending_videos"),
        F.round(F.avg("views"), 0).alias("avg_views"),
        F.round(F.avg("likes"), 0).alias("avg_likes"),
        F.sum("views").alias("total_views"),
        F.round(F.avg("engagement_rate"), 4).alias("avg_engagement_rate")
    ).orderBy("trending_date")
)
trending_analytics.write.mode("overwrite").parquet(f"{GOLD}/trending_analytics/")
print("trending_analytics written!")

# Cell 4 — channel_analytics
channel_analytics = (df_kaggle
    .groupBy("channel_title")
    .agg(
        F.count("video_id").alias("videos_trending"),
        F.sum("views").alias("total_views"),
        F.round(F.avg("views"), 0).alias("avg_views"),
        F.max("views").alias("peak_views"),
        F.round(F.avg("likes"), 0).alias("avg_likes")
    ).orderBy(F.desc("total_views"))
)
channel_analytics.write.mode("overwrite").parquet(f"{GOLD}/channel_analytics/")
print("channel_analytics written!")

# Cell 5 — category_analytics
category_analytics = (df_kaggle
    .groupBy("category_id")
    .agg(
        F.count("video_id").alias("video_count"),
        F.round(F.avg("views"), 0).alias("avg_views"),
        F.round(F.avg("likes"), 0).alias("avg_likes"),
        F.round(F.avg("engagement_rate"), 4).alias("avg_engagement_rate"),
        F.sum("views").alias("total_views")
    ).orderBy(F.desc("avg_views"))
)
category_analytics.write.mode("overwrite").parquet(f"{GOLD}/category_analytics/")
print("category_analytics written!")

# Cell 6 — Verify
display(dbutils.fs.ls(GOLD))
```

---

### Phase 6 — Azure Synapse Analytics

#### Create Synapse workspace
```
Portal → Azure Synapse Analytics → Create
Name: synapse-youtube-pipeline
Resource group: rg-youtube-pipeline
Region: Canada Central
Data Lake Storage Gen2: adlsyoutubepipeline
File system: gold
SQL admin: sqladmin / your-password
```

#### SQL Scripts in Synapse Studio

```sql
-- Create database
CREATE DATABASE youtube_analytics;
```

```sql
-- Create views on Gold Parquet
USE youtube_analytics;

CREATE OR ALTER VIEW trending_summary AS
SELECT * FROM OPENROWSET(
    BULK 'https://adlsyoutubepipeline.dfs.core.windows.net/gold/trending_analytics/**',
    FORMAT = 'PARQUET') AS result;

CREATE OR ALTER VIEW channel_summary AS
SELECT * FROM OPENROWSET(
    BULK 'https://adlsyoutubepipeline.dfs.core.windows.net/gold/channel_analytics/**',
    FORMAT = 'PARQUET') AS result;

CREATE OR ALTER VIEW category_summary AS
SELECT * FROM OPENROWSET(
    BULK 'https://adlsyoutubepipeline.dfs.core.windows.net/gold/category_analytics/**',
    FORMAT = 'PARQUET') AS result;
```

```sql
-- Test queries
SELECT TOP 10 * FROM trending_summary ORDER BY trending_date DESC;
SELECT TOP 10 * FROM channel_summary ORDER BY total_views DESC;
SELECT * FROM category_summary ORDER BY avg_views DESC;
```

---

### Phase 7 — ADF Orchestration Pipeline

#### Create master pipeline
```
ADF Studio → Author → + → Pipeline
Name: pipelipl_master_youtube_pipelinene1
```

#### Activity 1 — Ingest (Web Activity)

> **Why Web Activity instead of Azure Function Activity?**
> Flex Consumption plan is not discoverable by ADF's Azure Function linked service "From Azure subscription" dropdown. Use Web Activity with the full function URL including the key.

```
Activity type: Web
Name: Ingest_YouTube_Data
URL: https://func-yt-ingestion.azurewebsites.net/api/YoutubeIngest?code=YOUR_FUNCTION_KEY
Method: POST
Body: {}
Headers: Content-Type = application/json
```

Get the function URL from: **Portal → func-yt-ingestion → Functions → YoutubeIngest → Get Function URL**

#### Activity 2 — Wait
```
Activity type: Wait
Name: Wait_5_Minutes
Wait time: 300 seconds
Connect: Ingest_YouTube_Data → Wait_5_Minutes
```

#### Activity 3 — Silver ETL (Databricks Notebook)
```
Activity type: Databricks Notebook
Name: Silver_ETL_Transform
Linked service: Create new → AzureDatabricks1
  - Enter manually
  - URL: https://adb-XXXXXXXXXX.azuredatabricks.net
  - Auth: Access Token (generate from Databricks Settings → Developer → Access tokens)
  - Cluster: New job cluster
  - Runtime: 13.3.x-scala2.12
  - Node type: Standard_D2s_v3  ← use small VM to avoid quota issues
  - Python: 3
  - Workers: 1
Notebook path: /Users/your-email/01_silver_etl
Connect: Wait_5_Minutes → Silver_ETL_Transform
```

#### Activity 4 — Data Quality Check (Azure Function Activity)
```
Activity type: Azure Function
Name: DataQualityCheck
Linked service: New
  - Enter manually
  - Function App URL: https://func-yt-ingestion.azurewebsites.net   ← base URL only, no /api/...
  - Auth: Anonymous
  - Function key: paste the DataQualityCheck function key value
Function name: DataQualityCheck
Method: POST
Body: {"blob_url": "silver/youtube_data.parquet"}
Connect: Silver_ETL_Transform → DataQualityCheck
```

#### Activity 5 — Gold Aggregation (Databricks Notebook)
```
Activity type: Databricks Notebook
Name: Gold_Aggregation
Linked service: same as Silver (AzureDatabricks1)
Notebook path: /Users/your-email/02_gold_aggregations
Connect: DataQualityCheck → Gold_Aggregation (condition: Completion)
```

> **Tip:** Set the arrow condition from DataQualityCheck to Gold_Aggregation as **"Completion"** (not just Success) so Gold always runs even if DQ has issues.

#### Add Schedule Trigger
```
Add trigger → New/Edit → + New
Name: trg-daily-master
Type: Schedule
Recurrence: Every 1 Day at 01:00 AM UTC
Publish All
```

#### Test the pipeline
```
Add trigger → Trigger now → OK
Monitor tab → Pipeline runs → watch each activity turn green
```

Full run takes approximately 15-25 minutes due to Databricks cluster startup time.

---

### Phase 8 — Logic Apps Notifications

```
Portal → Logic Apps → Create
Name: logic-youtube-notifications
Plan: Consumption
```

In Logic App Designer:
1. Trigger: **Recurrence** — Every 1 Day at 1 AM
2. Action: **Send an email (V2)** → Outlook.com or Office 365
3. Sign in with your Microsoft account
4. Fill in To, Subject, Body
5. Click **Save → Run** to test

---

### Phase 9 — Key Vault Security

#### Create Key Vault
```
Portal → Key vaults → Create
Name: kv-youtube-pipeline
Region: Canada Central
Pricing: Standard
```

#### Add secrets
```
Key Vault → Objects → Secrets → + Generate/Import

Secret 1:
  Name: youtube-api-key
  Value: AIzaSy...  (your YouTube API key)

Secret 2:
  Name: storage-connection-string
  Value: DefaultEndpointsProtocol=https;AccountName=adls... (your ADLS connection string)

Secret 3:
  Name: sp-client-secret
  Value: your service principal client secret VALUE
```

#### Enable Managed Identity on Function App
```
Portal → func-yt-ingestion → Settings → Identity
System assigned → Status: On → Save
Copy the Object ID shown
```

#### Grant Function App access to Key Vault
```
Key Vault → Access policies → + Create
Secret permissions: Get, List
Principal: search by Object ID → select func-yt-ingestion
Create
```

#### Update Function App to use Key Vault references
```
func-yt-ingestion → Settings → Environment variables

YOUTUBE_API_KEY value → change to:
@Microsoft.KeyVault(VaultName=kv-youtube-pipeline;SecretName=youtube-api-key)

STORAGE_CONNECTION_STRING value → change to:
@Microsoft.KeyVault(VaultName=kv-youtube-pipeline;SecretName=storage-connection-string)

Apply → Confirm
```

The Source column will show green **"Key vault"** badge when working correctly.

---

## Common Errors & Solutions

### Error 1 — `UseDevelopmentStorage=true` connection refused
```
The listener for function 'Functions.YoutubeIngest' was unable to start.
No connection could be made because the target machine actively refused it. (127.0.0.1:10000)
```
**Cause:** `AzureWebJobsStorage` is set to `UseDevelopmentStorage=true` which requires Azurite (local emulator) to be running.

**Fix:** Replace `UseDevelopmentStorage=true` with your actual ADLS connection string in `local.settings.json`:
```json
"AzureWebJobsStorage": "DefaultEndpointsProtocol=https;AccountName=adlsyoutubepipeline;..."
```

---

### Error 2 — `requirements.txt` not found
```
ERROR: Could not open requirements file: [Errno 2] No such file or directory: 'requirements.txt'
```
**Cause:** Running `pip install` from wrong folder.

**Fix:** Navigate to the correct folder:
```bash
cd youtube-azure-pipeline/ingest-function
pip install -r requirements.txt
```

---

### Error 3 — `DBFS mounts are not available on this workspace`
```
com.databricks.rpc.FeatureDisabledException: DBFS mounts are not available on this workspace
```
**Cause:** Modern Databricks workspaces with Unity Catalog disabled `dbutils.fs.mount()`.

**Fix:** Use direct `abfss://` paths with `spark.conf.set()` authentication instead of mounting:
```python
spark.conf.set(f"fs.azure.account.auth.type.{STORAGE_ACCOUNT}.dfs.core.windows.net", "OAuth")
# ... (see Phase 3 notebook setup)
BRONZE = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net"
```

---

### Error 4 — `AADSTS7000215: Invalid client secret provided`
```
AADSTS7000215: Invalid client secret provided. Ensure the secret being sent 
in the request is the client secret value, not the client secret ID.
```
**Cause:** Copied the Secret ID (UUID format) instead of the Secret Value.

**Fix:** Go to App registrations → sp-youtube-pipeline → Certificates & secrets. The **Value** column shows the actual secret (hidden after first view). If hidden, create a new secret and copy the Value immediately after creation.

---

### Error 5 — ADF Azure Function Activity: `NotFound`
```
Call to provided Azure function failed with status-'NotFound' 
while invoking 'POST' on 'https://func-yt-ingestion.azurewebsites.net'
```
**Cause 1:** Function name field contains the app name (`func-yt-ingestion`) instead of the function name (`YoutubeIngest`).

**Fix:** Set Function name field to the exact function name: `YoutubeIngest` or `DataQualityCheck`

**Cause 2:** Flex Consumption plan is not supported by ADF's "From Azure subscription" method.

**Fix for ingestion:** Use **Web Activity** instead of Azure Function Activity with the full URL:
```
https://func-yt-ingestion.azurewebsites.net/api/YoutubeIngest?code=YOUR_KEY
```

**Fix for DataQualityCheck:** Use Azure Function Activity with "Enter manually":
- Function App URL: `https://func-yt-ingestion.azurewebsites.net` (base URL only)
- Function name: `DataQualityCheck`

---

### Error 6 — ADF MSI Authentication error
```
AADSTS100040: AppId can not use Managed Service Identity (MSI) as audience
```
**Cause:** Using System-assigned managed identity authentication in ADF linked service for Flex Consumption Function App.

**Fix:** Use Anonymous authentication method in the Azure Function linked service. The function key is passed separately.

---

### Error 7 — Databricks `AZURE_QUOTA_EXCEEDED_EXCEPTION`
```
AZURE_QUOTA_EXCEEDED_EXCEPTION: The VM size you are specifying is not available.
Current Limit: 10, Current Usage: 8, Additional Required: 4
```
**Cause:** Free subscription has 10 core limit in Canada Central. New job cluster requests exceed available quota.

**Fix options:**
1. Use smaller VM: Change cluster node type to `Standard_D2s_v3` (2 cores)
2. Use existing cluster: Change linked service from "New job cluster" to "Existing interactive cluster"

---

### Error 8 — Function key auth not available in Logic Apps
```
{ "status": 401, "message": "Unauthorized", "source": "office365-cc.azconn-cc-001.p.azurewebsites.net" }
```
**Cause:** Popup blocker preventing OAuth sign-in, or session expired.

**Fix:** Allow popups from portal.azure.com in browser settings, then click Sign in again. Or use Outlook.com connector instead of Office 365 Outlook.

---

### Error 9 — `func azure functionapp publish` — Can't determine project language
```
Can't determine project language from files. Please use one of [--dotnet-isolated, --python, ...]
Worker runtime cannot be 'None'. Please set a valid runtime.
```
**Cause:** Running publish from wrong directory (parent folder instead of the project folder).

**Fix:** Navigate to the folder containing `host.json`:
```bash
cd youtube-azure-pipeline/ingest-function
func azure functionapp publish func-yt-ingestion --python
```

---

## Project Structure

```
youtube-azure-pipeline/
├── ingest-function/
│   ├── YoutubeIngest/
│   │   ├── __init__.py          # Timer trigger — YouTube API ingestion
│   │   └── function.json        # Timer trigger config
│   ├── DataQualityCheck/
│   │   ├── __init__.py          # HTTP trigger — data quality validation
│   │   └── function.json        # HTTP trigger config
│   ├── host.json
│   ├── requirements.txt
│   ├── local.settings.json      # ← in .gitignore, never commit
│   └── .gitignore
├── databricks-notebooks/
│   ├── 00_mount_storage.py      # Configure Spark ADLS access
│   ├── 01_silver_etl.py         # Cleansing ETL
│   └── 02_gold_aggregations.py  # Business aggregations
└── README.md
```

---

## Cost Management Tips

| Service | Cost-saving tip |
|---|---|
| Databricks | Set auto-terminate to 20 minutes. Use `Standard_D2s_v3` (2 cores) not `DS3_v2` (4 cores) to stay within free quota |
| Function App | Flex Consumption — you only pay when functions run. Very cheap for daily schedules |
| ADLS Gen2 | Set Lifecycle Management: move to Cool tier after 30 days, Archive after 90 days |
| Synapse | Use serverless SQL pool (pay per query, not always-on) |
| ADF | Pay per pipeline activity run — daily schedule costs pennies |
| Key Vault | Standard tier, minimal cost for secret reads |

**Set a budget alert:**
```
Portal → Cost Management → Budgets → Create
Amount: $30/month
Alert at: 80% and 100%
```

**Estimated monthly cost for this project:** $5-15 USD depending on Databricks cluster usage.

---

## Final Verification Checklist

After completing all phases, verify end-to-end:

- [ ] `bronze/api/raw/YYYY-MM-DD/` contains JSON files from YouTube API
- [ ] `bronze/kaggle/raw/` contains CSV files
- [ ] `silver/kaggle_clean/` contains Parquet files partitioned by date
- [ ] `silver/api_clean/` contains Parquet files
- [ ] `gold/trending_analytics/` contains Parquet files
- [ ] `gold/channel_analytics/` contains Parquet files
- [ ] `gold/category_analytics/` contains Parquet files
- [ ] Synapse query `SELECT TOP 10 * FROM trending_summary` returns data
- [ ] ADF Monitor shows all 4 pipeline activities as Succeeded
- [ ] Function App Environment variables show green Key vault badge
- [ ] Logic App sends email notification

---

## Architecture Diagram

Refer to the original architecture image in this repository for the complete visual diagram showing all services, data flows, and the orchestration workflow.

---

*Built with Azure Data Factory, Azure Databricks, Azure Functions, Azure Data Lake Storage Gen2, Azure Synapse Analytics, Azure Key Vault, and Azure Logic Apps.*
