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

# # Metadata-Driven Data Validation
# This notebook performs data validation based on metadata stored in Delta tables.

# MARKDOWN ********************

# ## Setup and Imports


# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Load Library

# CELL ********************

# Load libraries
# MAGIC %run Utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Load Metadata

# CELL ********************

# Load validation rules
validation_rules_df = spark.read.table("metadata.tblValidationRules")
validation_rules_df.display()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Load ingest control for reference
ingest_control_df = spark.read.table("metadata.tblIngestControl")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Execute Validation

# CELL ********************

# Get latest run ID (from RunStats table)
# This should be passed from the ingest notebook or retrieved from SQL Database
run_id = 1  # TODO: Get actual run ID from RunStats table

# Process each validation rule
# validation_results = process_validation_rules(validation_rules_df, run_id, ingest_control_df, spark=spark)

# Or process individually:
validation_results = []
for row in validation_rules_df.collect():
    row_dict = row.asDict()
    # result = validate_data(row_dict, run_id, ingest_control_df, spark=spark)
    # validation_results.append(result)
    print(f"Would validate: RuleID {row_dict.get('ValidationRuleID')}, Criteria: {row_dict.get('ValidationCriteria')}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Save Validation Results

# CELL ********************

# Save validation results to SQL Database
# sql_connection_string = dbutils.secrets.get(scope="key-vault", key="sql-connection-string")
# save_validation_results(validation_results, spark=spark, sql_connection_string=sql_connection_string)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Summary

# CELL ********************

if validation_results:
    pass_count = sum(1 for r in validation_results if r.get("Status") == "Pass")
    fail_count = sum(1 for r in validation_results if r.get("Status") == "Fail")
    
    print(f"Total validations: {len(validation_results)}")
    print(f"Passed: {pass_count}")
    print(f"Failed: {fail_count}")
else:
    print("No validation results processed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
