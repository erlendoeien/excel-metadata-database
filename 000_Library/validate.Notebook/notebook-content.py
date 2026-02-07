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
Validation library - works as both standalone module and Fabric notebook library.
"""

import json
from datetime import datetime
from typing import Any, Dict, List, Optional

import pyspark.sql.functions as F



def resolve_connection_string(
    connection_name: Optional[str],
    sql_connection_string: Optional[str],
) -> Optional[str]:
    if sql_connection_string:
        return sql_connection_string
    if not connection_name:
        return None
    try:
        import sempy_labs
    except Exception as exc:
        raise ValueError("sempy_labs not available; provide sql_connection_string") from exc

    connections = sempy_labs.list_connections()
    names: set[str] = set()
    if hasattr(connections, "to_dict"):
        for record in connections.to_dict(orient="records"):
            for key in ("ConnectionName", "Name", "name", "connection_name"):
                value = record.get(key)
                if value:
                    names.add(str(value).strip())
                    break
    elif isinstance(connections, dict):
        names.update(str(key).strip() for key in connections.keys())
    elif isinstance(connections, (list, tuple, set)):
        for item in connections:
            if isinstance(item, dict):
                for key in ("ConnectionName", "Name", "name", "connection_name"):
                    value = item.get(key)
                    if value:
                        names.add(str(value).strip())
                        break
            else:
                names.add(str(item).strip())

    if connection_name.lower() not in {name.lower() for name in names}:
        raise ValueError(
            f"Connection '{connection_name}' not found. "
            "Use sempy_labs.list_connections() to see available names."
        )
    return sempy_labs.get_connection_string(connection_name)


def validate_data(validation_rule_row: Dict[str, Any], run_id: int, ingest_control_df=None, spark=None) -> Dict[str, Any]:
    """
    Validate data based on validation rule.
    Works in both notebook and standalone contexts.
    
    Args:
        validation_rule_row: Row from validation rules metadata
        run_id: Run ID from RunStats table
        ingest_control_df: Optional DataFrame with ingest control metadata
        spark: Optional SparkSession
    
    Returns:
        Dictionary with validation result
    """
    if spark is None:
        spark = get_spark()
    
    try:
        rule_id = validation_rule_row.get("BusinessKey") or validation_rule_row.get("ValidationRuleID")
        ingest_control_key = (
            validation_rule_row.get("IngestBusinessKey")
            or validation_rule_row.get("IngestControlID")
        )
        category = validation_rule_row["ValidationCategory"]
        scope = validation_rule_row["ValidationScope"]
        criteria = validation_rule_row["ValidationCriteria"]
        source_value = validation_rule_row.get("SourceValue")
        
        print(f"Validating RuleID: {rule_id}, Criteria: {criteria}")
        
        if spark is None:
            raise ValueError("Spark session required for validation")
        
        # Get ingest control info
        if ingest_control_df is None:
            ingest_control_df = spark.read.table("metadata.tblIngestControl")
        
        ingest_control = ingest_control_df.filter(
            F.col("BusinessKey") == ingest_control_key
        ).first()
        
        if not ingest_control:
            raise ValueError(f"Ingest control {ingest_control_key} not found")
        
        landing_path = ingest_control.get("LandingZonePath") or f"/lakehouse/default/Files/Archive/{ingest_control.get('SourceName','unknown')}/"
        file_type = (ingest_control.get("FileType") or "Parquet").lower()
        if file_type == "delta":
            file_name = ingest_control.get("FileName") or ingest_control.get("SourceTable", "data")
        else:
            file_name = ingest_control.get("FileName") or f"{ingest_control.get('SourceTable','data')}.{file_type}"

        # Read ingested data
        data_path = f"{landing_path}{file_name}"
        df = spark.read.parquet(data_path)
        
        # Perform validation based on criteria
        result = {
            "RunID": run_id,
            "ValidationRuleID": rule_id,
            "Status": "Pending",
            "SourceValue": source_value
        }
        
        if criteria == "RecordCount":
            target_value = df.count()
            result["TargetValue"] = str(target_value)
            if source_value:
                expected = int(source_value)
                if target_value == expected:
                    result["Status"] = "Pass"
                else:
                    result["Status"] = "Fail"
                    result["Difference"] = abs(target_value - expected)
                    result["DifferencePercent"] = abs((target_value - expected) / expected * 100) if expected > 0 else 0
        
        elif criteria == "ColumnCount":
            target_value = len(df.columns)
            result["TargetValue"] = str(target_value)
            if source_value:
                expected = int(source_value)
                if target_value == expected:
                    result["Status"] = "Pass"
                else:
                    result["Status"] = "Fail"
        
        elif criteria == "Completeness":
            # Check for null values
            null_counts = {}
            for col_name in df.columns:
                null_count = df.filter(F.col(col_name).isNull()).count()
                if null_count > 0:
                    null_counts[col_name] = null_count
            
            result["TargetValue"] = json.dumps(null_counts)
            if null_counts:
                result["Status"] = "Fail"
                result["Details"] = f"Found nulls in columns: {list(null_counts.keys())}"
            else:
                result["Status"] = "Pass"
        
        else:
            result["Status"] = "Pending"
            result["Details"] = f"Validation criteria '{criteria}' not yet implemented"
        
        result["ValidatedAt"] = datetime.now()
        print(f"  ✓ Validation result: {result['Status']}")
        
        return result
        
    except Exception as e:
        return {
            "RunID": run_id,
            "ValidationRuleID": validation_rule_row.get("BusinessKey") or validation_rule_row.get("ValidationRuleID", 0),
            "Status": "Fail",
            "ErrorMessage": str(e),
            "ValidatedAt": datetime.now()
        }


def process_validation_rules(validation_rules_df, run_id: int, ingest_control_df=None, spark=None) -> List[Dict[str, Any]]:
    """
    Process all validation rules.
    
    Args:
        validation_rules_df: DataFrame with validation rules
        run_id: Run ID from RunStats table
        ingest_control_df: Optional DataFrame with ingest control metadata
        spark: Optional SparkSession
    
    Returns:
        List of validation result dictionaries
    """
    if spark is None:
        spark = get_spark()
    
    if spark is None:
        raise ValueError("Spark session required. Provide spark parameter or run in notebook context.")
    
    validation_results = []
    for row in validation_rules_df.collect():
        row_dict = row.asDict()
        result = validate_data(row_dict, run_id, ingest_control_df, spark=spark)
        validation_results.append(result)
    
    return validation_results


def save_validation_results(
    validation_results: List[Dict[str, Any]],
    spark=None,
    sql_connection_string: Optional[str] = None,
    connection_name: Optional[str] = None,
):
    """
    Save validation results to SQL Database.
    
    Args:
        validation_results: List of validation result dictionaries
        spark: Optional SparkSession
        sql_connection_string: Optional SQL connection string
        connection_name: Optional Fabric connection name (resolved via sempy_labs)
    """
    if not validation_results:
        return
    
    if spark is None:
        spark = get_spark()
    
    if spark is None:
        print("⚠️  Spark session not available, cannot save validation results")
        return
    
    # Convert to DataFrame
    results_df = spark.createDataFrame(validation_results)
    
    # Write to SQL Database if connection string provided
    sql_connection_string = resolve_connection_string(connection_name, sql_connection_string)

    if sql_connection_string:
        results_df.write \
            .format("jdbc") \
            .option("url", sql_connection_string) \
            .option("dbtable", "ValidationResults") \
            .mode("append") \
            .save()
        print(f"✓ Saved {len(validation_results)} validation results to SQL Database")
    else:
        print("⚠️  SQL connection string not provided, skipping database write")
        print(f"   Processed {len(validation_results)} validation results")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
