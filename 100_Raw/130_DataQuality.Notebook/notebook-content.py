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

# # 130_DataQuality
# Runs metadata-driven data quality checks for ingest (default) or other layers.

# MARKDOWN ********************

# ## Setup and Imports

# CELL ********************

from datetime import datetime, timezone
import json
import uuid
from typing import Any, Dict, List, Optional

import pyspark.sql.functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

layer_schema = "validate"
source_name = ""
source_table = ""
rules_str = ""
metadata_str = ""
run_id = None
write_results = "false"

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
        data_sources_df.select("SourceName", "BusinessKey"),
        on="SourceName",
        how="left",
    )
    if source_name:
        metadata_df = metadata_df.filter(F.col("SourceName") == source_name)
    if source_table:
        metadata_df = metadata_df.filter(F.col("SourceTable") == source_table)
    return list(metadata_df.pandas_api().to_dict(orient="index").values())


def _load_rules() -> List[Dict[str, Any]]:
    if rules_str:
        return json.loads(rules_str)
    rules_df = spark.read.table("metadata.tblDataQualityRules").filter(F.col("IsActive") == "Yes")
    if source_table:
        rules_df = rules_df.filter(F.col("IngestBusinessKey").contains(source_table))
    return list(rules_df.pandas_api().to_dict(orient="index").values())


def _parse_business_keys(value: Optional[str]) -> List[str]:
    if not value:
        return []
    return [key.strip() for key in str(value).split(",") if key.strip()]


def _evaluate_rule(
    df,
    rule: Dict[str, Any],
    records_checked: int,
) -> Dict[str, Any]:
    rule_name = rule.get("RuleName") or rule.get("BusinessKey") or "UnnamedRule"
    rule_scope = rule.get("RuleScope")
    rule_type = rule.get("RuleType")
    column_name = rule.get("ColumnName")
    expression = rule.get("RuleDefinition")

    status = "Pass"
    records_failed = 0
    details = None

    if rule_scope == "Column" and rule_type == "Completeness":
        if column_name and column_name in df.columns:
            records_failed = df.filter(F.col(column_name).isNull()).count()
            details = f"Nulls in {column_name}"
        else:
            status = "Skipped"
            details = f"Column {column_name} not found"
    elif expression:
        try:
            if rule_scope == "Table":
                rule_value = df.selectExpr(f"({expression}) as rule_pass").collect()[0].rule_pass
                status = "Pass" if rule_value else "Fail"
                records_failed = 0 if rule_value else records_checked
                details = f"Table rule: {expression}"
            else:
                records_failed = df.filter(~F.expr(expression)).count()
                details = f"Rule expression: {expression}"
        except Exception as exc:
            status = "Error"
            details = f"Failed to evaluate rule: {exc}"
    else:
        status = "Skipped"
        details = "No rule definition available"

    if status in {"Pass", "Fail"}:
        status = "Fail" if records_failed else "Pass"

    failure_rate = (records_failed / records_checked) if records_checked else None
    return {
        "RuleName": rule_name,
        "RuleType": rule_type,
        "RuleScope": rule_scope,
        "ColumnName": column_name,
        "Status": status,
        "RecordsChecked": records_checked,
        "RecordsFailed": records_failed,
        "FailureRate": failure_rate,
        "Details": details,
        "QualityRuleID": rule.get("__rowid__"),
    }


def _business_key_duplicate_check(
    df,
    table_name: str,
    business_keys: List[str],
    records_checked: int,
) -> Dict[str, Any]:
    if not business_keys:
        return {
            "RuleName": "BusinessKeyDuplicate",
            "RuleType": "Consistency",
            "RuleScope": "Table",
            "ColumnName": None,
            "Status": "Skipped",
            "RecordsChecked": records_checked,
            "RecordsFailed": 0,
            "FailureRate": None,
            "Details": f"No business keys for {table_name}",
            "QualityRuleID": None,
        }

    dup_groups = (
        df.groupBy([F.col(key) for key in business_keys])
        .count()
        .filter(F.col("count") > 1)
    )
    duplicate_rows = dup_groups.select(F.sum(F.col("count") - 1).alias("dup_rows")).collect()[0].dup_rows
    duplicate_rows = int(duplicate_rows or 0)

    status = "Fail" if duplicate_rows else "Pass"
    failure_rate = (duplicate_rows / records_checked) if records_checked else None
    return {
        "RuleName": "BusinessKeyDuplicate",
        "RuleType": "Consistency",
        "RuleScope": "Table",
        "ColumnName": None,
        "Status": status,
        "RecordsChecked": records_checked,
        "RecordsFailed": duplicate_rows,
        "FailureRate": failure_rate,
        "Details": f"Duplicate rows on keys: {', '.join(business_keys)}",
        "QualityRuleID": None,
    }


metadata_records = _load_metadata()
rules = _load_rules()

results: List[Dict[str, Any]] = []

for record in metadata_records:
    table_name = record.get("SourceTable")
    ingest_key = record.get("BusinessKey") or record.get("IngestBusinessKey") or table_name
    load_type = str(record.get("LoadType") or "Full").strip().title()
    business_keys = _parse_business_keys(record.get("PrimaryKeys") or record.get("BusinessKey"))

    if not table_name:
        continue
    if source_table and table_name != source_table:
        continue

    table_identifier = f"{layer_schema}.{table_name}"
    if not spark.catalog.tableExists(table_identifier):
        print(f"⚠️  Table not found: {table_identifier}")
        continue

    df = spark.table(table_identifier)
    records_checked = df.count()

    if load_type == "Full":
        results.append(
            _business_key_duplicate_check(df, table_name, business_keys, records_checked)
        )

    for rule in rules:
        if rule.get("IngestBusinessKey") and rule.get("IngestBusinessKey") != ingest_key:
            continue
        results.append(_evaluate_rule(df, rule, records_checked))


if results:
    results_df = spark.createDataFrame(results).withColumn(
        "CheckedAt", F.lit(datetime.now(timezone.utc).isoformat(timespec="seconds"))
    )
    results_df.display()

    if str(write_results).lower() == "true" and run_id:
        writable = results_df.filter(F.col("QualityRuleID").isNotNull())
        if writable.count():
            payload = (
                writable.withColumn("CheckGUID", F.lit(str(uuid.uuid4())))
                .withColumn("RunID", F.lit(int(run_id)))
                .withColumn("Result", F.col("Details"))
                .select(
                    "CheckGUID",
                    "RunID",
                    "QualityRuleID",
                    "Status",
                    "Result",
                    "RecordsChecked",
                    "RecordsFailed",
                    "FailureRate",
                    "CheckedAt",
                    "Details",
                )
            )
            payload.write.mode("append").mssql("dbo.DataQualityCheckResults")
            print("✓ Saved data quality results to SQL Database")
else:
    print("No data quality checks executed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
