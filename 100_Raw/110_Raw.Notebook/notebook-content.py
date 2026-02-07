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

# # 110_Raw Orchestration
# Orchestrates raw-layer loads per table, passing metadata and watermarks to the template notebook.

# MARKDOWN ********************

# ## Setup and Imports

# CELL ********************

%run utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime
import json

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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Load Metadata

# CELL ********************

if metadata_str:
    metadata = json.loads(metadata_str)
    metadata_df = spark.createDataFrame(metadata)
else:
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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Run Raw Loads

# CELL ********************

run_timestamp_value = get_run_timestamp_str(run_timestamp)

notebook_runs = []
for row in metadata_df.toPandas().to_dict(orient="records"):
    table_name = row.get("SourceTable")
    source_name_value = row.get("SourceName")
    if not table_name:
        continue

    notebook_runs.append(
        {
            "name": f"{source_name_value}-{table_name}",
            "path": "110_Raw_Template",
            "args": {
                "source_name": source_name_value,
                "source_table": table_name,
                "metadata_str": json.dumps([row], default=str),
                "watermarks_str": watermarks_str,
                "run_timestamp": run_timestamp_value,
                "useRootDefaultLakehouse": True,
            },
        }
    )
DAG = {"activities": notebook_runs}
if notebook_runs:
    notebookutils.notebook.validateDAG(DAG)
    results = notebookutils.notebook.runMultiple(DAG)
    print("✓ Raw load notebooks completed")
else:
    print("No raw notebooks to run")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
