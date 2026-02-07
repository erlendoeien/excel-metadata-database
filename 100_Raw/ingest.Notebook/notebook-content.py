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
# META     },
# META     "mirrored_db": {
# META       "known_mirrored_dbs": []
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Metadata-Driven Data Ingestion
# This notebook performs data ingestion based on metadata stored in Delta tables.

# MARKDOWN ********************

# ## Setup and Imports


# CELL ********************

try:
    import kagglehub, pydantic
except (ImportError, ModuleNotFoundError):
    print("kagglehub or is not installed - installing")
    get_ipython().run_line_magic('pip', 'install kagglehub pydantic -q --force')
    notebookutils.session.restartPython()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import kagglehub

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run Utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Load Library

# CELL ********************

from datetime import datetime, timezone

import pyspark.sql.functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# # Save run statistics to SQL Database
# import com.microsoft.sqlserver.jdbc.spark
# var_lib = notebookutils.variableLibrary.getLibrary("Config")
# spark.conf.set("spark.mssql.connector.default.url", var_lib.audit_conn_str)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SRC_LAKEHOUSE_NAME = "OlistInsights"
DST_LAKEHOUSE_NAME = SRC_LAKEHOUSE_NAME
# SRC_LH, DST_LH = notebookutils.lakehouse.get(SRC_LAKEHOUSE_NAME), notebookutils.lakehouse.get(DST_LAKEHOUSE_NAME)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Load Metadata

# CELL ********************

# Load ingest control metadata
ingest_control_df = spark.read.table("metadata.tblIngestControl").filter(F.col("IsActive") == "Yes")
display(ingest_control_df)
# Load data sources
data_sources_df = spark.read.table("metadata.tblDataSources")
display(data_sources_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Create Ingest DAG for each source type
# ### Assumes all ingests are notebooks

# CELL ********************

# Orchestrate ingestion notebooks per data source
run_timestamp_iso = get_run_timestamp_str()
source_types_df = ingest_control_df.join(
    data_sources_df.select("SourceName", "SourceType", "SourceNamespace", "ConnectionName"),
    on="SourceName",
    how="left",
)

raw_workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
raw_lakehouse_name = DST_LAKEHOUSE_NAME

notebook_runs = []
for source_name, group in source_types_df.toPandas().groupby("SourceName"):
    print(source_name)
    source_type = group["SourceType"].iloc[0] if "SourceType" in group else None
    notebook_name = f"100_Ingest_{source_type}"
    metadata_str = group.to_json(orient="records", date_format="iso", date_unit="us")

    notebook_runs.append(
        {
            "name": f"{source_name}",
            "path": notebook_name,
            "args": {
                "metadata_str": metadata_str,
                "run_timestamp": run_timestamp_iso,
                "source_type": source_type,
                "useRootDefaultLakehouse": True,
                "raw_lakehouse_name": raw_lakehouse_name,
                "raw_workspace_id": raw_workspace_id,
                "source_name": source_name,
            },
        }
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if notebook_runs:
    notebookutils.notebook.validateDAG({"activities": notebook_runs})
    results = notebookutils.notebook.runMultiple({"activities": notebook_runs})
    print("✓ Ingest notebooks completed")
else:
    print("No ingest notebooks to run")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
