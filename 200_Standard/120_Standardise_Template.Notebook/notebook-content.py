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

# # 120_Standardise Template
# Applies standardisation rules to raw tables and creates/updates standard MLVs.

# MARKDOWN ********************

# ## Setup and Imports

# CELL ********************

%run Library/transform

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os
from typing import Any, Dict, List

import pyspark.sql.functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

source_name = ""
source_table = ""
target_schema = ""
target_table = ""
source_ingest_key = ""
raw_schema = ""
standardise_schema = ""
standard_schema = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

RAW_SCHEMA = raw_schema or os.getenv("RAW_SCHEMA", "raw")
STANDARDISE_SCHEMA = standardise_schema or os.getenv("STANDARDISE_SCHEMA", "standardise")
STANDARD_SCHEMA = standard_schema or os.getenv("STANDARD_SCHEMA", "200_Standard")

transformation_rules_df = spark.read.table("metadata.tblTransformationRules").filter(
    F.col("IsActive") == "Yes"
)
ingest_control_df = spark.read.table("metadata.tblIngestControl")
data_quality_rules_df = spark.read.table("metadata.tblDataQualityRules").filter(
    F.col("IsActive") == "Yes"
)

target_schema_value = target_schema or STANDARDISE_SCHEMA
target_table_value = target_table or source_table
if not target_table_value:
    raise ValueError("Target table must be specified for standardisation")

target_rules = transformation_rules_df.filter(
    (F.col("TargetSchema") == target_schema_value) & (F.col("TargetTable") == target_table_value)
).orderBy("ExecutionOrder")
target_rule_rows = target_rules.collect()
if not target_rule_rows:
    raise ValueError(f"No transformation rules found for {target_schema_value}.{target_table_value}")

source_ingest_key_value = source_ingest_key or target_rule_rows[0]["SourceIngestBusinessKey"]
source_control = ingest_control_df.filter(F.col("BusinessKey") == source_ingest_key_value).first()
if not source_control:
    raise ValueError(f"Source ingest control {source_ingest_key_value} not found")

source_control_dict = source_control.asDict()
source_table_value = source_table or source_control_dict.get("SourceTable")
if not source_table_value:
    raise ValueError(f"Source table not found for ingest key {source_ingest_key_value}")

raw_table_name = f"{RAW_SCHEMA}.{source_table_value}"
df = spark.table(raw_table_name)

explicit_renames = {column_name: column_name for column_name in df.columns}
for rule in target_rule_rows:
    if rule["TransformationType"] != "Rename":
        continue
    source_col = rule["SourceColumn"]
    target_col = rule["TargetColumn"]
    if source_col and target_col and source_col != target_col:
        explicit_renames[source_col] = target_col

df, rename_map, key_columns = standardize_dataframe(
    df,
    explicit_renames,
    source_control_dict,
    target_table_value,
    spark=spark,
)

for rule in target_rule_rows:
    if rule["TransformationType"] == "Rename":
        continue
    df = apply_transformation(df, rule.asDict(), spark=spark, rename_map=rename_map)

full_table_name = f"{target_schema_value}.{target_table_value}"
transformed_data = {
    full_table_name: {
        "df": df,
        "load_type": source_control_dict.get("LoadType"),
        "key_columns": key_columns,
    }
}
save_transformed_data(transformed_data, spark=spark)


def quote_identifier(name: str) -> str:
    escaped = name.replace("`", "``")
    return f"`{escaped}`"


def _normalize_constraint_name(value: str) -> str:
    safe = "".join(ch if ch.isalnum() else "_" for ch in value.strip())
    return safe.lower()[:80] or "dq_rule"


def build_constraints(rule_rows: List[Dict[str, Any]]) -> str:
    constraint_parts = []
    for rule in rule_rows:
        rule_name = rule.get("RuleName") or rule.get("BusinessKey") or "dq_rule"
        rule_type = rule.get("RuleType")
        rule_scope = rule.get("RuleScope")
        column_name = rule.get("ColumnName")
        rule_definition = rule.get("RuleDefinition")

        check_expr = rule_definition
        if not check_expr and rule_type == "Completeness" and rule_scope == "Column" and column_name:
            check_expr = f"{quote_identifier(column_name)} IS NOT NULL"

        if not check_expr:
            continue

        constraint_name = _normalize_constraint_name(rule_name)
        constraint_parts.append(
            f"CONSTRAINT {constraint_name} CHECK ({check_expr}) ON MISMATCH FAIL"
        )

    if not constraint_parts:
        return ""

    joined = ",\n    ".join(constraint_parts)
    return f"(\n    {joined}\n)"


def build_mlv_sql(schema_name: str, table_name: str, columns: List[str], constraints_sql: str) -> str:
    select_list = ",\n  ".join([quote_identifier(col_name) for col_name in columns])
    constraint_block = f"\n{constraints_sql}\n" if constraints_sql else "\n"
    return (
        f"CREATE OR REPLACE MATERIALIZED LAKE VIEW "
        f"{quote_identifier(STANDARD_SCHEMA)}.{quote_identifier(table_name)}"
        f"{constraint_block}"
        f"AS\nSELECT\n  {select_list}\n"
        f"FROM {quote_identifier(schema_name)}.{quote_identifier(table_name)}"
    )


spark.sql(f"CREATE SCHEMA IF NOT EXISTS {quote_identifier(STANDARD_SCHEMA)}")

all_rules = [row.asDict() for row in data_quality_rules_df.collect()]
if source_ingest_key_value:
    all_rules = [
        row for row in all_rules if row.get("IngestBusinessKey") == source_ingest_key_value
    ]
constraints_sql = build_constraints(all_rules)
statement = build_mlv_sql(target_schema_value, target_table_value, df.columns, constraints_sql)
spark.sql(statement)
print(f"Created or replaced MLV: {STANDARD_SCHEMA}.{target_table_value}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
