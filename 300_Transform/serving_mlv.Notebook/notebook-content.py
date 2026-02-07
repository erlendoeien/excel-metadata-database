# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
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

# # Generate 300_Serving Materialized Lake Views
# This notebook inspects the Delta tables in the standardise layer and drafts
# Materialized Lake View (MLV) definitions for the 300_Serving layer.
# Suggested conventions:
# - Serving schema: `300_Serving`
# - View naming: use the same name as the source table, or add a prefix (e.g. `mlv_`)
# - Keep column order identical to the standardise layer
# - Add semantic column aliases only when needed
# - Use `CREATE OR REPLACE MATERIALIZED LAKE VIEW` (adjust if your workspace expects a different keyword)

# MARKDOWN ********************

# ## Metadata-driven view generation
# Uses ingest metadata to align tables and apply business keys as primary key hints.

# MARKDOWN ********************

# ## 300 notebook sync
# If a `300_Serving` notebook exists, missing views are appended under a "Not validated" section.

# CELL ********************

import os
import re
from typing import List, Optional

SOURCE_SCHEMA = os.getenv("STANDARDISE_SCHEMA", "standardise-schema")
SERVING_SCHEMA = os.getenv("SERVING_SCHEMA", "300_Serving")
VIEW_PREFIX = os.getenv("SERVING_VIEW_PREFIX", "")
EXECUTE_MLV = os.getenv("EXECUTE_MLV", "false").lower() == "true"
CREATE_SCHEMA = os.getenv("CREATE_SERVING_SCHEMA", "true").lower() == "true"
SERVING_NOTEBOOK_PATH = os.getenv(
    "SERVING_NOTEBOOK_PATH", "300_Serving.Notebook/notebook-content.py"
)


def quote_identifier(name: str) -> str:
    escaped = name.replace("`", "``")
    return f"`{escaped}`"


def parse_business_keys(value: Optional[str]) -> List[str]:
    if not value:
        return []
    return [key.strip() for key in str(value).split(",") if key.strip()]


def build_mlv_sql(
    schema_name: str,
    table_name: str,
    columns: List[str],
    primary_keys: Optional[List[str]] = None,
    include_not_validated: bool = False,
) -> str:
    view_name = f"{VIEW_PREFIX}{table_name}"
    select_list = ",\n  ".join([quote_identifier(col_name) for col_name in columns])
    header = ""
    if primary_keys:
        header = f"-- Primary key: {', '.join(primary_keys)}\n"
    if include_not_validated:
        header = f"{header}-- Not validated\n"
    return (
        f"{header}CREATE OR REPLACE MATERIALIZED LAKE VIEW "
        f"{quote_identifier(SERVING_SCHEMA)}.{quote_identifier(view_name)} AS\n"
        f"SELECT\n  {select_list}\n"
        f"FROM {quote_identifier(schema_name)}.{quote_identifier(table_name)}"
    )


if CREATE_SCHEMA:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {quote_identifier(SERVING_SCHEMA)}")

ingest_control_df = spark.read.table("metadata.tblIngestControl")
data_sources_df = spark.read.table("metadata.tblDataSources")
ingest_metadata_df = ingest_control_df.join(
    data_sources_df.select("SourceName", "BusinessKey"),
    on="SourceName",
    how="left",
)

metadata_rows = ingest_metadata_df.select("SourceTable", "PrimaryKeys", "BusinessKey").collect()
table_names = []
table_key_map = {}
for row in metadata_rows:
    table_name = row["SourceTable"]
    if not table_name:
        continue
    if not spark.catalog.tableExists(f"{SOURCE_SCHEMA}.{table_name}"):
        continue
    table_names.append(table_name)
    business_keys = row["PrimaryKeys"] or row["BusinessKey"]
    table_key_map[table_name] = parse_business_keys(business_keys)

mlv_statements = []
for table_name in table_names:
    df = spark.table(f"{quote_identifier(SOURCE_SCHEMA)}.{quote_identifier(table_name)}")
    statement = build_mlv_sql(
        SOURCE_SCHEMA,
        table_name,
        df.columns,
        primary_keys=table_key_map.get(table_name),
    )
    mlv_statements.append({"table": table_name, "view": f"{VIEW_PREFIX}{table_name}", "sql": statement})

mlv_statements_df = spark.createDataFrame(mlv_statements)
mlv_statements_df.display()

if EXECUTE_MLV:
    for statement in mlv_statements:
        spark.sql(statement["sql"])
        print(f"Created MLV: {SERVING_SCHEMA}.{statement['view']}")


def _table_in_notebook(notebook_text: str, schema_name: str, table_name: str) -> bool:
    escaped_schema = re.escape(schema_name)
    escaped_table = re.escape(table_name)
    pattern = rf"from\\s+`?{escaped_schema}`?\\s*\\.\\s*`?{escaped_table}`?"
    return re.search(pattern, notebook_text, flags=re.IGNORECASE) is not None


if os.path.exists(SERVING_NOTEBOOK_PATH):
    with open(SERVING_NOTEBOOK_PATH, "r", encoding="utf-8") as handle:
        notebook_text = handle.read()

    missing_statements = []
    for table_name in table_names:
        if _table_in_notebook(notebook_text, SOURCE_SCHEMA, table_name):
            continue
        df = spark.table(f"{quote_identifier(SOURCE_SCHEMA)}.{quote_identifier(table_name)}")
        missing_statements.append(
            build_mlv_sql(
                SOURCE_SCHEMA,
                table_name,
                df.columns,
                primary_keys=table_key_map.get(table_name),
                include_not_validated=True,
            )
        )

    if missing_statements:
        appended_block = "\n".join(
            [
                "",
                "# MARKDOWN ********************",
                "",
                "# ## Not validated",
                "# The views below were added automatically because they were missing.",
                "",
                "# CELL ********************",
                "",
                "not_validated_statements = [",
                *[f'    """{statement}""",' for statement in missing_statements],
                "]",
                "",
                "for statement in not_validated_statements:",
                "    spark.sql(statement)",
                "    print(statement)",
            ]
        )
        with open(SERVING_NOTEBOOK_PATH, "a", encoding="utf-8") as handle:
            handle.write(appended_block)
        print(f"✓ Appended {len(missing_statements)} missing views to {SERVING_NOTEBOOK_PATH}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
