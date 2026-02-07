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
Ingestion library - works as both standalone module and Fabric notebook library.
"""

from datetime import datetime
from typing import Any, Dict, List, Optional

RUN_TIMESTAMP_FORMAT = "%Y%m%dT%H%M%S"


def get_run_timestamp_str(value: Optional[str] = None) -> str:
    if value:
        return value
    return datetime.now().strftime(RUN_TIMESTAMP_FORMAT)


def parse_run_timestamp_str(value: str) -> datetime:
    return datetime.strptime(value, RUN_TIMESTAMP_FORMAT)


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


def ingest_data(ingest_control_row: Dict[str, Any], spark=None) -> Dict[str, Any]:
    """
    Ingest data based on ingest control configuration.
    Works in both notebook and standalone contexts.
    
    Args:
        ingest_control_row: Row from ingest control metadata
        spark: Optional SparkSession (if None, will try to get from globals)
    
    Returns:
        Dictionary with run statistics
    """

    ingest_key = (
        ingest_control_row.get("BusinessKey")
        or ingest_control_row.get("IngestBusinessKey")
        or ingest_control_row.get("SourceTable")
    )
    source_table = ingest_control_row.get("SourceTable", "<unknown>")
    print(f"Processing Ingest: {ingest_key}, Table: {source_table}")

    # Create run stat record
    run_stat = {
        "IngestBusinessKey": ingest_key,
        "StartTime": datetime.now(),
        "Status": "Running",
    }

    # TODO: Implement actual data ingestion based on source_type
    # This is a template - implement based on your source types
    records_processed = 0

    # Update run stat
    run_stat["Status"] = "Success"
    run_stat["EndTime"] = datetime.now()
    run_stat["RecordsProcessed"] = records_processed

    print(f"  ✓ Ingested {records_processed} records")

    return run_stat


def process_ingest_control(ingest_control_df, data_sources_df=None, spark=None) -> List[Dict[str, Any]]:
    """
    Process all active ingest controls.
    
    Args:
        ingest_control_df: DataFrame with ingest control metadata
        data_sources_df: Optional DataFrame with data sources
        spark: Optional SparkSession
    
    Returns:
        List of run statistics dictionaries
    """
    
    run_stats = []
    for row in ingest_control_df.collect():
        row_dict = row.asDict()
        run_stat = ingest_data(row_dict, spark=spark)
        run_stats.append(run_stat)
    
    return run_stats


def save_run_stats(
    run_stats: List[Dict[str, Any]],
    table_name: str = "dbo.RunStats",
):
    """
    Save run statistics to SQL Database.
    
    Args:
        run_stats: List of run statistics dictionaries
        spark: Optional SparkSession
        sql_connection_string: Optional SQL connection string
        connection_name: Optional Fabric connection name (resolved via sempy_labs)
    """
    if not run_stats:
        return
    # Convert to DataFrame
    run_stats_df = spark.createDataFrame(run_stats)
    
    # Write to SQL Database if url provided

    if sql_url:
        run_stats_df.write.mode("append").mssql(table_name)
        print(f"✓ Saved {len(run_stats)} run statistics to SQL Database ({table_name})")
    else:
        print("⚠️  SQL url not provided, skipping database write")
        print(f"   Processed {len(run_stats)} run statistics")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
