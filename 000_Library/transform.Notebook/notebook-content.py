# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

"""
Transformation library - works as both standalone module and Fabric notebook library.
"""

import re
from typing import Any, Dict, List, Optional

# Handle pyspark imports
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    TimestampType,
)


def get_spark():
    """Get Spark session - works in both notebook and standalone contexts"""
    return globals().get('spark')


def normalize_column_name(column_name: str) -> str:
    """Normalize column names to snake_case."""
    if column_name is None:
        return ""
    name = str(column_name).strip()
    name = re.sub(r"[\s\-]+", "_", name)
    name = re.sub(r"(.)([A-Z][a-z]+)", r"\1_\2", name)
    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
    name = re.sub(r"[^0-9a-zA-Z_]", "_", name)
    name = re.sub(r"_+", "_", name)
    return name.strip("_").lower()


def parse_primary_keys(primary_keys: Optional[str]) -> List[str]:
    if not primary_keys:
        return []
    return [key.strip() for key in re.split(r"[;,]", primary_keys) if key.strip()]


def build_rename_map(columns: List[str], explicit_renames: Dict[str, str]) -> Dict[str, str]:
    rename_map: Dict[str, str] = {}
    used_targets: Dict[str, str] = {}
    for column_name in columns:
        target_name = explicit_renames.get(column_name) or normalize_column_name(column_name)
        if not target_name:
            target_name = column_name

        if target_name in used_targets and column_name not in explicit_renames:
            suffix = 1
            while f"{target_name}_{suffix}" in used_targets:
                suffix += 1
            target_name = f"{target_name}_{suffix}"

        rename_map[column_name] = target_name
        used_targets[target_name] = column_name
    return rename_map


def apply_column_renames(df: DataFrame, rename_map: Dict[str, str]) -> DataFrame:
    for source_name, target_name in rename_map.items():
        if source_name in df.columns and source_name != target_name:
            df = df.withColumnRenamed(source_name, target_name)
    return df


def resolve_column_name(column_name: str, rename_map: Optional[Dict[str, str]] = None) -> str:
    if rename_map and column_name in rename_map:
        return rename_map[column_name]
    return normalize_column_name(column_name)


def standardize_dataframe(
    df: DataFrame,
    explicit_renames: Dict[str, str],
    ingest_control_row: Dict[str, Any],
    target_table: str,
    spark=None,
) -> tuple[DataFrame, Dict[str, str], List[str]]:
    """
    Apply standardisation rules:
    - Normalize column names to snake_case (default)
    - Apply explicit rename rules (override default normalization)
    - De-duplicate incremental loads based on business keys
    - Add <entity>_key column from business keys
    """
    if spark is None:
        spark = get_spark()

    rename_map = build_rename_map(df.columns, explicit_renames)
    df = apply_column_renames(df, rename_map)

    primary_keys = parse_primary_keys(ingest_control_row.get("PrimaryKeys"))
    key_columns = [
        resolve_column_name(key, rename_map)
        for key in primary_keys
        if resolve_column_name(key, rename_map) in df.columns
    ]

    load_type = ingest_control_row.get("LoadType")
    incremental_column = ingest_control_row.get("IncrementalColumn")

    if load_type == "Incremental" and key_columns:
        if incremental_column:
            incremental_col = resolve_column_name(incremental_column, rename_map)
            if incremental_col in df.columns:
                window = Window.partitionBy([F.col(key) for key in key_columns]).orderBy(
                    F.col(incremental_col).desc_nulls_last()
                )
                df = df.withColumn("_row_number", F.row_number().over(window)) \
                       .filter(F.col("_row_number") == 1) \
                       .drop("_row_number")
            else:
                df = df.dropDuplicates(key_columns)
        else:
            df = df.dropDuplicates(key_columns)

    entity_key_column = f"{normalize_column_name(target_table)}_key"
    if key_columns and entity_key_column not in df.columns:
        df = df.withColumn(
            entity_key_column,
            F.concat_ws("|", *[F.coalesce(F.col(key).cast("string"), F.lit("")) for key in key_columns])
        )

    return df, rename_map, key_columns


def apply_transformation(
    df: DataFrame,
    transformation_rule_row: Dict[str, Any],
    spark=None,
    rename_map: Optional[Dict[str, str]] = None,
) -> DataFrame:
    """
    Apply a single transformation rule to a DataFrame.
    Works in both notebook and standalone contexts.
    
    Args:
        df: Input DataFrame
        transformation_rule_row: Row from transformation rules metadata
        spark: Optional SparkSession
    
    Returns:
        Transformed DataFrame
    """
    if spark is None:
        spark = get_spark()
    
    try:
        rule_id = transformation_rule_row.get("BusinessKey") or transformation_rule_row.get("RuleName")
        trans_type = transformation_rule_row["TransformationType"]
        source_col = transformation_rule_row["SourceColumn"]
        target_col = transformation_rule_row["TargetColumn"]
        expression = transformation_rule_row["TransformationExpression"]
        execution_order = transformation_rule_row["ExecutionOrder"]
        
        resolved_source_col = resolve_column_name(source_col, rename_map)
        resolved_target_col = resolve_column_name(target_col, rename_map) if target_col else target_col

        print(f"Applying transformation {execution_order}: {trans_type} ({source_col} -> {target_col})")
        
        if trans_type == "Rename":
            df = df.withColumnRenamed(resolved_source_col, resolved_target_col)
        
        elif trans_type == "Cast":
            # Parse expression like "CAST([Column] AS INT)"
            # Extract target type from expression
            if "INT" in expression.upper():
                target_type = IntegerType()
            elif "STRING" in expression.upper() or "VARCHAR" in expression.upper():
                target_type = StringType()
            elif "DOUBLE" in expression.upper() or "FLOAT" in expression.upper():
                target_type = DoubleType()
            elif "DATE" in expression.upper():
                target_type = DateType()
            elif "TIMESTAMP" in expression.upper():
                target_type = TimestampType()
            else:
                target_type = StringType()
            
            df = df.withColumn(resolved_target_col, F.col(resolved_source_col).cast(target_type))
        
        elif trans_type == "Filter":
            # Expression should be a filter condition
            df = df.filter(F.expr(expression))
        
        elif trans_type == "Custom":
            # Apply custom expression
            df = df.withColumn(resolved_target_col, F.expr(expression))
        
        else:
            print(f"  ⚠️  Transformation type '{trans_type}' not yet implemented")
        
        print("  ✓ Transformation applied")
        return df
        
    except Exception as e:
        print(f"  ❌ Error applying transformation: {e}")
        return df


def process_transformations(transformation_rules_df, ingest_control_df=None, spark=None) -> Dict[str, Dict[str, Any]]:
    """
    Process all transformations grouped by target schema/table.
    
    Args:
        transformation_rules_df: DataFrame with transformation rules
        ingest_control_df: Optional DataFrame with ingest control metadata
        spark: Optional SparkSession
    
    Returns:
        Dictionary mapping target schema.table to transformed data and metadata
    """
    if spark is None:
        spark = get_spark()
    
    if spark is None:
        raise ValueError("Spark session required. Provide spark parameter or run in notebook context.")
    
    if ingest_control_df is None:
        ingest_control_df = spark.read.table("metadata.tblIngestControl")
    
    # Group transformations by target schema/table
    target_groups = transformation_rules_df.groupBy("TargetSchema", "TargetTable").agg(
        {"ExecutionOrder": "min"}
    ).orderBy("min(ExecutionOrder)")
    
    results = {}
    
    # Process each target group
    for target_group in target_groups.collect():
        target_schema = target_group["TargetSchema"]
        target_table = target_group["TargetTable"]
        
        print(f"\nProcessing target: {target_schema}.{target_table}")
        
        # Get source ingest control
        source_ingest_key = transformation_rules_df.filter(
            (F.col("TargetSchema") == target_schema) & 
            (F.col("TargetTable") == target_table)
        ).first()["SourceIngestBusinessKey"]
        
        # Get source data
        source_control = ingest_control_df.filter(
            F.col("BusinessKey") == source_ingest_key
        ).first()
        
        if not source_control:
            print(f"  ❌ Source ingest control {source_ingest_key} not found")
            continue
        
        landing_path = source_control.get("LandingZonePath") or f"/lakehouse/default/Files/Archive/{source_control.get('SourceName','unknown')}/"
        file_type = (source_control.get("FileType") or "Parquet").lower()
        if file_type == "delta":
            file_name = source_control.get("FileName") or source_control.get("SourceTable", "data")
        else:
            file_name = source_control.get("FileName") or f"{source_control.get('SourceTable','data')}.{file_type}"
        source_path = f"{landing_path}{file_name}"
        
        # Read source data
        df = spark.read.parquet(source_path)
        print(f"  ✓ Loaded source data: {source_path} ({df.count()} rows)")
        
        # Get transformations for this target
        target_rules = transformation_rules_df.filter(
            (F.col("TargetSchema") == target_schema) & 
            (F.col("TargetTable") == target_table)
        ).orderBy("ExecutionOrder")
        
        target_rule_rows = target_rules.collect()
        explicit_renames = {
            row["SourceColumn"]: row["TargetColumn"]
            for row in target_rule_rows
            if row["TransformationType"] == "Rename"
        }

        # Apply standardisation rules first (explicit renames override defaults)
        source_control_dict = source_control.asDict()
        df, rename_map, key_columns = standardize_dataframe(
            df,
            explicit_renames,
            source_control_dict,
            target_table,
            spark=spark,
        )

        # Apply remaining transformations in order
        for rule in target_rule_rows:
            if rule["TransformationType"] == "Rename":
                continue
            rule_dict = rule.asDict()
            df = apply_transformation(df, rule_dict, spark=spark, rename_map=rename_map)

        results[f"{target_schema}.{target_table}"] = {
            "df": df,
            "load_type": source_control_dict.get("LoadType"),
            "primary_keys": source_control_dict.get("PrimaryKeys"),
            "incremental_column": source_control_dict.get("IncrementalColumn"),
            "key_columns": key_columns,
        }
    
    return results


def save_transformed_data(transformed_data: Dict[str, Dict[str, Any]], spark=None):
    """
    Save transformed data to Delta tables.
    
    Args:
        transformed_data: Dictionary mapping schema.table to data/metadata
        spark: Optional SparkSession
    """
    if not transformed_data:
        return
    
    if spark is None:
        spark = get_spark()
    
    if spark is None:
        print("⚠️  Spark session not available, cannot save transformed data")
        return
    
    for table_name, payload in transformed_data.items():
        df = payload["df"]
        load_type = payload.get("load_type", "Full")
        key_columns = payload.get("key_columns") or []

        if load_type == "Incremental":
            if not key_columns:
                print(f"  ⚠️  No business keys for {table_name}, appending data")
                df.write.mode("append").format("delta").saveAsTable(table_name)
            else:
                if not spark.catalog.tableExists(table_name):
                    df.write.mode("overwrite").format("delta").saveAsTable(table_name)
                else:
                    try:
                        from delta.tables import DeltaTable
                        merge_condition = " AND ".join(
                            [f"target.`{key}` = source.`{key}`" for key in key_columns]
                        )
                        delta_table = DeltaTable.forName(spark, table_name)
                        delta_table.alias("target").merge(
                            df.alias("source"),
                            merge_condition
                        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
                    except Exception as e:
                        print(f"  ⚠️  Delta merge failed for {table_name}: {e}")
                        df.write.mode("append").format("delta").saveAsTable(table_name)

        elif load_type == "Append":
            df.write.mode("append").format("delta").saveAsTable(table_name)
        else:
            df.write.mode("overwrite").format("delta").saveAsTable(table_name)

        print(f"  ✓ Saved transformed data: {table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
