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

# # 110_Raw Template
# Loads ingest files and builds/updates raw Delta tables in the `validate` schema.

# MARKDOWN ********************

# ## Setup and Imports

# CELL ********************

%run ingest

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime, timezone
import json
import os
from typing import Any, Dict, List, Optional

import pyspark.sql.functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

source_name = ""
source_table = ""
run_timestamp = ""
metadata_str = ""
watermarks_str = ""
validate_schema = "raw"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def _load_metadata() -> List[Dict[str, Any]]:
    if metadata_str:
        return json.loads(metadata_str)

    ingest_control_df = spark.read.table("metadata.tblIngestControl").filter(F.col("IsActive") == "Yes")
    data_sources_df = spark.read.table("metadata.tblDataSources")
    metadata_df = ingest_control_df.join(
        data_sources_df.select("SourceName", "SourceType", "SourceNamespace", "ConnectionName", "SourceURL", "BusinessKey"),
        on="SourceName",
        how="left",
    )
    if source_name:
        metadata_df = metadata_df.filter(F.col("SourceName") == source_name)
    if source_table:
        metadata_df = metadata_df.filter(F.col("SourceTable") == source_table)
    return list(metadata_df.pandas_api().to_dict(orient="index").values())


def _load_watermarks() -> List[Dict[str, Any]]:
    if watermarks_str:
        return json.loads(watermarks_str)
    return []


def _build_business_key_column(df, table_name: str, primary_keys: Optional[str]):
    if not primary_keys:
        return df
    keys = [key.strip() for key in str(primary_keys).split(",") if key.strip()]
    if not keys:
        return df
    missing = [key for key in keys if key not in df.columns]
    if missing:
        print(f"⚠️  Missing business key columns for {table_name}: {missing}")
        return df
    return df.withColumn(
        f"{table_name}_key",
        F.concat_ws("|", *[F.col(key).cast("string") for key in keys]),
    )


def _resolve_watermark(
    watermarks: List[Dict[str, Any]],
    ingest_control_id: Optional[Any],
) -> tuple[Optional[str], Optional[str]]:
    if not ingest_control_id:
        return None, None
    for row in watermarks:
        if row.get("IngestControlID") == ingest_control_id:
            return row.get("WatermarkColumn"), row.get("LastWatermarkValue")
    return None, None


run_timestamp_value = get_run_timestamp_str(run_timestamp)
run_dt = parse_run_timestamp_str(run_timestamp_value)
run_date_parts = {
    "year": f"{run_dt.year:04d}",
    "month": f"{run_dt.month:02d}",
    "day": f"{run_dt.day:02d}",
}

metadata_records = _load_metadata()
watermarks = _load_watermarks()

if not metadata_records:
    raise ValueError("No metadata records found for raw ingestion")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {validate_schema}")

for record in metadata_records:
    source_name_value = record.get("SourceName") or source_name
    source_table_value = record.get("SourceTable") or source_table
    if not source_table_value:
        continue

    load_type = str(record.get("LoadType") or "Full").strip().title()
    ingest_control_id = record.get("__rowid__")
    landing_path = record.get("LandingZonePath")
    if landing_path:
        base_path = landing_path
    else:
        base_path = os.path.join("Files", "Archive", source_name_value, source_table_value, load_type)

    df = spark.read.parquet(base_path)

    watermark_column, watermark_value = _resolve_watermark(watermarks, ingest_control_id)
    if load_type == "Incremental" and watermark_column and watermark_value:
        if watermark_column in df.columns:
            df = df.filter(F.col(watermark_column) >= F.lit(watermark_value))
            print(f"✓ Incremental predicate pushdown on {watermark_column} >= {watermark_value}")
        else:
            print(f"⚠️  Watermark column {watermark_column} not found in data")
    elif load_type == "Full":
        if {"ingest_year", "ingest_month", "ingest_day", "dt"}.issubset(df.columns):
            df = df.filter(
                (F.col("ingest_year") == F.lit(run_date_parts["year"]))
                & (F.col("ingest_month") == F.lit(run_date_parts["month"]))
                & (F.col("ingest_day") == F.lit(run_date_parts["day"]))
                & (F.col("dt") == F.lit(run_timestamp_value))
            )
            print(f"✓ Full load for dt == {run_timestamp_value}")
        elif "dt" in df.columns:
            df = df.filter(F.col("dt") == F.lit(run_timestamp_value))
            print(f"✓ Full load for dt == {run_timestamp_value}")
        else:
            print("⚠️  Partition columns not found; loading full dataset")

    df = _build_business_key_column(df, source_table_value, record.get("PrimaryKeys"))

    full_table_name = f"{validate_schema}.{source_table_value}"
    if spark.catalog.tableExists(full_table_name):
        existing_schema = spark.table(full_table_name).schema.json()
        incoming_schema = df.schema.json()
        if existing_schema != incoming_schema:
            raise ValueError(f"Schema mismatch for {full_table_name}")
    else:
        from delta.tables import DeltaTable

        DeltaTable.createIfNotExists(spark).tableName(full_table_name).addColumns(df.schema).execute()
        spark.sql(
            f"ALTER TABLE {full_table_name} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        )

    write_mode = "overwrite" if load_type == "Full" else "append"
    df.write.format("delta").mode(write_mode).saveAsTable(full_table_name)
    print(f"✓ Saved raw data to {full_table_name} ({write_mode})")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
