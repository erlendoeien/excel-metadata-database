# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "4d14d4cf-8e6e-4d7f-bdf6-ffbbc295e41e",
# META       "default_lakehouse_name": "OlistInsights",
# META       "default_lakehouse_workspace_id": "81e0a789-df05-42d5-b44b-3d2bbeae07ff",
# META       "known_lakehouses": [
# META         {
# META           "id": "4d14d4cf-8e6e-4d7f-bdf6-ffbbc295e41e"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Kaggle Ingestion (Olist datasets)

# CELL ********************

try:
    import kagglehub
except (ImportError, ModuleNotFoundError):
    print("Package is not installed - installing")
    get_ipython().run_line_magic('pip', 'install kagglehub -q --force')
    notebookutils.session.restartPython()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime, timezone
import json
import uuid
import com.microsoft.sqlserver.jdbc.spark
import pyspark.sql.functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

source_type = "KAGGLE_API"
source_name = "Kaggle Brazilian Ecommerce"
raw_workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
raw_lakehouse_name = "OlistInsights"
metadata_str = ""
run_timestamp = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os

var_lib = notebookutils.variableLibrary.getLibrary("Config")

kaggle_username = notebookutils.credentials.getSecret(var_lib.key_vault_uri, "kaggle-username")
kaggle_api_key = notebookutils.credentials.getSecret(var_lib.key_vault_uri, "kaggle-api-key")
audit_conn_str = var_lib.audit_conn_str
spark.conf.set("spark.mssql.connector.default.url", audit_conn_str)

if kaggle_username:
    os.environ["KAGGLE_USERNAME"] = kaggle_username
if kaggle_api_key:
    os.environ["KAGGLE_KEY"] = kaggle_api_key

if not os.getenv("KAGGLE_USERNAME") or not os.getenv("KAGGLE_KEY"):
    raise ValueError("KAGGLE_USERNAME and KAGGLE_KEY must be provided")
spark.conf.get("spark.mssql.connector.default.url")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run ingest

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

if metadata_str:
    metadata = json.loads(metadata_str)
else:
    ingest_control_df = spark.read.table("metadata.tblIngestControl").filter(F.col("IsActive") == "Yes")
    data_sources_df = spark.read.table("metadata.tblDataSources")
    metadata = list(
        ingest_control_df.join(
            data_sources_df.select("SourceName", "SourceType", "SourceNamespace", "ConnectionName", "SourceURL", "BusinessKey"),
            on="SourceName",
            how="left",
        )
        .filter(F.col("SourceName") == source_name)
        .pandas_api()
        .to_dict(orient="index")
        .values()
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Download Kaggle datasets

# CELL ********************

spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
spark.conf.set("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from kagglehub import KaggleDatasetAdapter

source_url = "https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce"
run_timestamp = get_run_timestamp_str(run_timestamp)
run_dt = parse_run_timestamp_str(run_timestamp)
# run_timestamp_iso = run_dt.isoformat(timespec="seconds")
run_date_parts = {
    "year": f"{run_dt.year:04d}",
    "month": f"{run_dt.month:02d}",
    "day": f"{run_dt.day:02d}",
}

run_stats = []
watermarks = []

for meta_row in metadata:
    table_start_dt = datetime.now(timezone.utc)
    dataset_url = meta_row.get("SourceURL") or meta_row.get("SourceUrl") or source_url
    dataset_name = dataset_url.split("datasets")[-1].lstrip("/")
    source_table = meta_row["SourceTable"]
    load_type = str(meta_row.get("LoadType") or "Full").strip().title()
    ingest_control_id = meta_row.get("__rowid__")
    print(dataset_name, source_table)

    pdf = kagglehub.dataset_load(
        KaggleDatasetAdapter.PANDAS,
        f"{dataset_name}/versions/2",
        f"{source_table}.csv",
    )
    df = spark.createDataFrame(pdf)
    df = (
        df.withColumns({
            "run_timestamp": F.lit(run_dt),
            "table_ingest_timestamp": F.lit(table_start_dt),
            "ingest_year": F.lit(run_date_parts['year']),
            "ingest_month": F.lit(run_date_parts['month']),
            "ingest_day": F.lit(run_date_parts['day']),
            "dt": F.lit(run_timestamp)
        })
    )

    archive_base = f"Files/Archive/{source_name}/{source_table}/{load_type}"
    (df
        .write
        .mode("overwrite")
        .partitionBy("ingest_year", "ingest_month", "ingest_day", "dt")
        .parquet(archive_base)
    )

    record_count = df.count()
    table_end = datetime.now(timezone.utc)
    run_stats.append(
        {
            "RunGUID": notebookutils.runtime.context["rootRunId"] or  notebookutils.runtime.context["activityId"],
            "IngestControlID": ingest_control_id,
            "StartTime": table_start_dt,
            "EndTime": table_end,
            "Status": "Success",
            "RecordsProcessed": record_count,
            "RecordsInserted": record_count,
            "DurationSeconds": (table_end - table_start_dt).total_seconds(),
        }
    )

    incremental_column = meta_row.get("IncrementalColumn")
    watermark_value = None
    watermark_column = None
    if incremental_column and incremental_column in df.columns:
        watermark_value = (
            df.select(F.max(F.col(incremental_column)).alias("max_value"))
            .collect()[0]
            .max_value
        )
        watermark_column = incremental_column
    else:
        watermark_column = "table_ingest_timestamp"
        watermark_value = table_start_dt

    if ingest_control_id:
        watermarks.append(
            {
                "IngestControlID": ingest_control_id,
                "WatermarkColumn": watermark_column,
                "LastWatermarkValue": str(watermark_value) if watermark_value is not None else None,
                "LastUpdated": datetime.now(timezone.utc),
                "Notes": "Auto-updated by ingest_kaggle",
            }
        )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

if run_stats:
    try:
        run_stats_df = spark.createDataFrame(run_stats)
        run_stats_df.write.mode("append").option("url", audit_conn_str).mssql("audit.RunStats")
        print(f"✓ Logged {len(run_stats)} run statistics")
    except Exception as exc:
        print(f"⚠️  Failed to write run statistics: {exc}")
        #raise

if watermarks:
    try:
        watermarks_df = spark.createDataFrame(watermarks)
        watermarks_df.write.mode("append").option("url", audit_conn_str).mssql("audit.Watermarks")
        print(f"✓ Updated {len(watermarks)} watermarks")
    except Exception as exc:
        print(f"⚠️  Failed to write watermarks: {exc}")
        #raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
