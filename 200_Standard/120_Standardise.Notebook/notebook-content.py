# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# MAGIC %%configure
# MAGIC {
# MAGIC     "defaultLakehouse": {
# MAGIC         "name": "OlistInsights"
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 120_Standardise Orchestration
# Orchestrates standardisation per target table, calling the template notebook.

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

import pyspark.sql.functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

source_name = ""
source_table = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Load Metadata

# CELL ********************

transformation_rules_df = spark.read.table("metadata.tblTransformationRules").filter(
    F.col("IsActive") == "Yes"
)
ingest_control_df = spark.read.table("metadata.tblIngestControl")

target_groups_df = transformation_rules_df.groupBy(
    "TargetSchema",
    "TargetTable",
    "SourceIngestBusinessKey",
).agg(F.min("ExecutionOrder").alias("MinExecutionOrder"))

target_groups_df = target_groups_df.join(
    ingest_control_df.select("BusinessKey", "SourceName", "SourceTable"),
    target_groups_df["SourceIngestBusinessKey"] == ingest_control_df["BusinessKey"],
    how="left",
).select(
    "TargetSchema",
    "TargetTable",
    "SourceIngestBusinessKey",
    "MinExecutionOrder",
    "SourceName",
    "SourceTable",
)

if source_name:
    target_groups_df = target_groups_df.filter(F.col("SourceName") == source_name)
if source_table:
    target_groups_df = target_groups_df.filter(F.col("SourceTable") == source_table)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Run Standardisation Template

# CELL ********************

notebook_runs = []
for row in target_groups_df.orderBy("MinExecutionOrder").toPandas().to_dict(orient="records"):
    target_schema_value = row.get("TargetSchema")
    target_table_value = row.get("TargetTable")
    source_name_value = row.get("SourceName")
    source_table_value = row.get("SourceTable")
    source_ingest_key = row.get("SourceIngestBusinessKey")

    if not target_table_value or not source_table_value:
        continue

    notebook_runs.append(
        {
            "name": f"{source_name_value}-{target_table_value}",
            "path": "120_Standardise_Template",
            "args": {
                "source_name": source_name_value,
                "source_table": source_table_value,
                "target_schema": target_schema_value,
                "target_table": target_table_value,
                "source_ingest_key": source_ingest_key,
                "useRootDefaultLakehouse": True,
            },
        }
    )

DAG = {"activities": notebook_runs}
if notebook_runs:
    notebookutils.notebook.validateDAG(DAG)
    results = notebookutils.notebook.runMultiple(DAG)
    print("✓ Standardise notebooks completed")
else:
    print("No standardise notebooks to run")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
