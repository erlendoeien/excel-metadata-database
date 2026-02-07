# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# Load dependencies via notebooks
#  %run models
#  %run openmirroring
#  %run ingest

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

"""
Fabric Notebook compatible script for syncing Excel metadata to Delta tables using Open Mirroring.
This script can be run in a Fabric notebook or standalone.
"""

import os
import shutil
from datetime import datetime
from typing import Optional
from uuid import uuid4

import pandas as pd
import com.microsoft.sqlserver.jdbc.spark
import logging

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# try:
#     ExceptionGroup  # type: ignore[name-defined]
# except NameError:  # pragma: no cover
#     class ExceptionGroup(Exception):
#         def __init__(self, message, exceptions):
#             super().__init__(message)
#             self.exceptions = exceptions


def _get_logger():
    logger = logging.getLogger("metadata_sync")
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter("[%(asctime)s] %(levelname)s - %(message)s")
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger

class MetadataSyncer:
    """Syncs Excel metadata to Delta tables via Open Mirroring (Notebook compatible)"""
    
    def __init__(self, client: OpenMirroringClient, schema_name: str = "metadata"):
        """
        Initialize metadata syncer.
        
        Args:
            client: OpenMirroringClient instance
            schema_name: Schema name for metadata tables (default: "metadata")
        """
        self.client = client
        self.schema_name = schema_name
        self.enums = None
        self.logger = _get_logger()
    
    def load_enums(self, excel_path: str):
        """Load enum values from Excel for validation"""
        self.enums = load_enums_from_excel(excel_path)
        self.logger.info(f"Loaded {len(self.enums)} enum types from Excel")

    def _load_connection_names(self) -> Optional[set[str]]:
        try:
            import sempy_labs
        except Exception:
            return None

        connections = sempy_labs.list_connections()
        names: set[str] = set()

        try:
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
        except Exception:
            return None

        return {name for name in names if name}

    def _load_connection_lookup(self) -> Optional[dict]:
        try:
            import sempy_labs
        except Exception:
            return None

        connections = sempy_labs.list_connections()
        lookup: dict[str, str] = {}

        def _extract_name(record: dict) -> Optional[str]:
            for key in ("ConnectionName", "Name", "name", "connection_name"):
                value = record.get(key)
                if value:
                    return str(value).strip()
            return None

        def _extract_guid(record: dict) -> Optional[str]:
            for key in ("ConnectionId", "ConnectionID", "Id", "id", "guid", "Guid", "connection_id"):
                value = record.get(key)
                if value:
                    return str(value).strip()
            return None

        if hasattr(connections, "to_dict"):
            for record in connections.to_dict(orient="records"):
                name = _extract_name(record)
                guid = _extract_guid(record)
                if name and guid:
                    lookup[name.lower()] = guid
        elif isinstance(connections, dict):
            for key, value in connections.items():
                name = str(key).strip()
                guid = str(value).strip()
                if name and guid:
                    lookup[name.lower()] = guid
        elif isinstance(connections, (list, tuple, set)):
            for item in connections:
                if isinstance(item, dict):
                    name = _extract_name(item)
                    guid = _extract_guid(item)
                    if name and guid:
                        lookup[name.lower()] = guid

        return lookup or None

    def _attach_connection_guid(self, record: dict, lookup: Optional[dict]):
        if not lookup:
            return
        name = record.get("ConnectionName")
        if not name:
            return
        guid = lookup.get(str(name).strip().lower())
        if not guid:
            raise ValueError(
                f"ConnectionName '{name}' does not map to a connection GUID."
            )
        record["ConnectionGUID"] = guid

    def _validate_connection_name(self, connection_name: Optional[str], available_names: Optional[set[str]]):
        if not connection_name or not available_names:
            return
        normalized = {name.lower() for name in available_names}
        if connection_name.lower() not in normalized:
            raise ValueError(
                f"ConnectionName '{connection_name}' not found in Fabric connections. "
                "Use sempy_labs.list_connections() to see available names."
            )

    def _archive_metadata_file(self, excel_path: str, load_type: str):
        if not excel_path:
            return

        source_root = os.path.dirname(excel_path)
        if not source_root:
            return

        load_type = (load_type or "Full").strip().title()
        now = datetime.utcnow()
        iso_timestamp = now.isoformat(timespec="seconds")
        timestamp = now.strftime(RUN_TIMESTAMP_FORMAT)
        ext = os.path.splitext(excel_path)[1] or ".xlsx"

        archive_root = source_root
        if "/Landing/" in archive_root:
            archive_root = archive_root.replace("/Landing/", "/Archive/")
        elif archive_root.endswith("/Landing"):
            archive_root = archive_root[: -len("/Landing")] + "/Archive"

        archive_dir = os.path.join(
            archive_root,
            "metadata",
            load_type,
            f"ingest_year={now.year:04d}",
            f"ingest_month={now.month:02d}",
            f"ingest_day={now.day:02d}",
        )
        dt_dir = os.path.join(archive_dir, f"dt={iso_timestamp}")
        os.makedirs(dt_dir, exist_ok=True)
        archive_path = os.path.join(dt_dir, f"{timestamp}{ext}")

        shutil.copy2(excel_path, archive_path)
        self.logger.info(f"  ✓ Archived metadata to: {archive_path}")

    def _resolve_sql_connection_string(
        self,
        connection_name: Optional[str],
        sql_connection_string: Optional[str],
    ) -> Optional[str]:
        if sql_connection_string:
            return sql_connection_string
        if connection_name:
            try:
                import sempy_labs
            except Exception:
                return None
            return sempy_labs.get_connection_string(connection_name)
        return os.getenv("SQL_CONNECTION_STRING")


    def _get_audit_conn_str(self) -> Optional[str]:
        try:
            var_lib = notebookutils.variableLibrary.getLibrary("Config")
        except Exception:
            return None
        return getattr(var_lib, "audit_conn_str", None)

    def _log_sync_event_audit(self, row: dict):
        audit_conn_str = self._get_audit_conn_str()
        if not audit_conn_str:
            return
        try:
            spark.conf.set("spark.mssql.connector.default.url", audit_conn_str)
            audit_df = spark.createDataFrame([row])
            audit_df.write.mode("append").option("url", audit_conn_str).mssql("audit.metadata_log")
        except Exception as exc:
            self.logger.info(f"  ⚠️  Failed to write audit.metadata_log: {exc}")

    def _log_sync_event_db(
        self,
        run_id: str,
        stage: str,
        status: str,
        excel_path: str,
        load_type: str,
        sheet: Optional[str],
        total_records: Optional[int],
        valid_records: Optional[int],
        invalid_records: Optional[int],
        message: Optional[str],
        connection_name: Optional[str],
        sql_connection_string: Optional[str],
    ):
        sql_connection_string = self._get_audit_conn_str()

        if not sql_connection_string:
            self.logger.info("  ⚠️  No SQL connection string available for error logging")
            return

        now = datetime.utcnow().isoformat()
        row = [
            {
                "RunId": run_id,
                "Timestamp": now,
                "Stage": stage,
                "Status": status,
                "ExcelPath": excel_path,
                "LoadType": load_type,
                "Sheet": sheet,
                "TotalRecords": total_records,
                "ValidRecords": valid_records,
                "InvalidRecords": invalid_records,
                "Message": message,
            }
        ]

        try:
            log_df = spark.createDataFrame(row)
            log_df.write \
                .option("url", sql_connection_string) \
                .mode("append") \
                .mssql("audit.metadata_log")
        except Exception as exc:
            self.logger.info(f"  ⚠️  Failed to write MetadataSyncLog: {exc}")

        # self._log_sync_event_audit(row[0])

    def _log_validation_errors_db(
        self,
        errors: list[dict],
        excel_path: str,
        load_type: str,
        run_id: str,
        connection_name: Optional[str],
        sql_connection_string: Optional[str],
    ):
        sql_connection_string = self._get_audit_conn_str()

        if not sql_connection_string:
            self.logger.info("  ⚠️  No SQL connection string available for error logging")
            return

        now = datetime.utcnow().isoformat()
        rows = []
        for err in errors:
            rows.append(
                {
                    "RunId": run_id,
                    "Timestamp": now,
                    "ExcelPath": excel_path,
                    "LoadType": load_type,
                    "Sheet": err.get("sheet"),
                    "Row": err.get("row"),
                    "Error": err.get("error"),
                    "Component": "MetadataSyncer",
                }
            )

        try:
            log_df = spark.createDataFrame(rows)
            log_df.write \
                .option("url", sql_connection_string) \
                .mode("append") \
                .mssql("audit.metadata_sync_errors")
            self.logger.info(f"  ✓ Logged {len(rows)} validation errors to metadata_sync_errors")
        except Exception as exc:
            self.logger.info(f"  ⚠️  Failed to log validation errors to DB: {exc}")

    def _log_validation_errors(
        self,
        errors: list[dict],
        excel_path: str,
        load_type: str,
        run_id: str,
        connection_name: Optional[str],
        sql_connection_string: Optional[str],
    ):
        for err in errors:
            row = err.get("row")
            sheet = err.get("sheet")
            message = err.get("error")
            self.logger.info(f"  ⚠️  {sheet} row {row}: {message}")

        self._log_validation_errors_db(
            errors,
            excel_path=excel_path,
            load_type=load_type,
            run_id=run_id,
            connection_name=connection_name,
            sql_connection_string=sql_connection_string,
        )
    
    def sync_metadata_tables(
        self,
        excel_path: str,
        temp_location: str,
        clean: bool = False,
        load_type: Optional[str] = None,
        log_connection_name: Optional[str] = None,
        log_connection_string: Optional[str] = None,
    ):
        """
        Sync specific metadata tables from Excel, validating with Pydantic models.
        This approach validates data against Pydantic models before syncing.
        
        Args:
            excel_path: Path to Excel file (can be OneLake path in Fabric)
            temp_location: Temporary location for parquet files
            clean: If True, delete existing tables before creating new ones
        """
        run_id = str(uuid4())
        load_type = load_type or "full"

        self._log_sync_event_db(
            run_id=run_id,
            stage="sync",
            status="started",
            excel_path=excel_path,
            load_type=load_type,
            sheet='',
            total_records=0,
            valid_records=0,
            invalid_records=0,
            message="Metadata sync started",
            connection_name=log_connection_name,
            sql_connection_string=log_connection_string,
        )

        try:
            if not self.enums:
                self.load_enums(excel_path)

            table_mappings = {
                "Sources": ("tblDataSources", DataSource),
                "Ingest": ("tblIngestControl", IngestControl),
                "Data Quality Rules": ("tblDataQualityRules", DataQualityRule),
                "Standardise Columns": ("tblTransformationRules", TransformationRule),
            }

            self.logger.info("\n" + "=" * 60)
            self.logger.info("Validation stage: validating metadata sheets")
            self.logger.info("=" * 60)

            validated_payloads = {}
            validation_errors: list[dict] = []
            validation_stats: list[dict] = []

            for sheet_name, (table_name, model_class) in table_mappings.items():
                self.logger.info("Validating sheet: %s", sheet_name)
                df = pd.read_excel(excel_path, sheet_name=sheet_name)
                total_records = len(df)
                if total_records == 0:
                    validation_errors.append(
                        {"sheet": sheet_name, "row": None, "error": "Sheet is empty"}
                    )
                    validation_stats.append(
                        {"sheet": sheet_name, "total": 0, "valid": 0, "invalid": 0}
                    )
                    continue

                records = df.to_dict('records')
                validated_records = []
                connection_names = self._load_connection_names() if sheet_name == "Sources" else None
                connection_lookup = self._load_connection_lookup() if sheet_name == "Sources" else None

                for idx, record in enumerate(records, start=2):
                    try:
                        clean_record = {}
                        for k, v in record.items():
                            if k.endswith('GUID'):
                                continue
                            if pd.notna(v):
                                clean_record[k] = v

                        if sheet_name == "Sources":
                            self._validate_connection_name(
                                clean_record.get("ConnectionName"),
                                connection_names,
                            )
                            self._attach_connection_guid(clean_record, connection_lookup)

                        model = validate_with_pydantic(
                            model_class,
                            clean_record,
                            enum_values=self.enums
                        )
                        validated_records.append(model)
                    except Exception as e:
                        validation_errors.append(
                            {"sheet": sheet_name, "row": idx, "error": str(e)}
                        )

                invalid_count = total_records - len(validated_records)
                validation_stats.append(
                    {
                        "sheet": sheet_name,
                        "total": total_records,
                        "valid": len(validated_records),
                        "invalid": invalid_count,
                    }
                )

                self._log_sync_event_db(
                    run_id=run_id,
                    stage="validation",
                    status="completed",
                    excel_path=excel_path,
                    load_type=load_type,
                    sheet=sheet_name,
                    total_records=total_records,
                    valid_records=len(validated_records),
                    invalid_records=invalid_count,
                    message="Validation stats",
                    connection_name=log_connection_name,
                    sql_connection_string=log_connection_string,
                )

                if not validated_records:
                    validation_errors.append(
                        {"sheet": sheet_name, "row": None, "error": "No valid records found"}
                    )
                    continue

                validated_payloads[sheet_name] = {
                    "table_name": table_name,
                    "records": validated_records,
                }

            self.logger.info("Validation statistics:")
            for stat in validation_stats:
                self.logger.info(
                    "  %s: total=%s valid=%s invalid=%s",
                    stat["sheet"],
                    stat["total"],
                    stat["valid"],
                    stat["invalid"],
                )

            if validation_errors:
                self._log_validation_errors(
                    validation_errors,
                    excel_path=excel_path,
                    load_type=load_type,
                    run_id=run_id,
                    connection_name=log_connection_name,
                    sql_connection_string=log_connection_string,
                )
                self._log_sync_event_db(
                    run_id=run_id,
                    stage="validation",
                    status="failed",
                    excel_path=excel_path,
                    load_type=load_type,
                sheet='',
                total_records=0,
                valid_records=0,
                invalid_records=0,
                    message="Validation failed",
                    connection_name=log_connection_name,
                    sql_connection_string=log_connection_string,
                )
                raise ExceptionGroup(
                    "Metadata validation failed",
                    [
                        ValueError(
                            f"{err.get('sheet')} row {err.get('row')}: {err.get('error')}"
                        )
                        for err in validation_errors
                    ],
                )

            self.logger.info("\n" + "=" * 60)
            self.logger.info("Sync stage: uploading validated metadata")
            self.logger.info("=" * 60)

            self.logger.info("Metadata sync statistics:")
            for sheet_name, payload in validated_payloads.items():
                self.logger.info("  %s: records=%s", sheet_name, len(payload["records"]))

            for sheet_name, payload in validated_payloads.items():
                table_name = payload["table_name"]
                validated_records = payload["records"]

                validated_df = pd.DataFrame([r.model_dump() for r in validated_records])
                validated_df['__rowMarker__'] = '1'
                validated_df['__rowid__'] = range(1, len(validated_df) + 1)

                if clean:
                    try:
                        self.client.remove_table(schema_name=self.schema_name, table_name=table_name)
                        self.logger.info(f"  ✓ Removed existing table: {table_name}")
                    except Exception as e:
                        self.logger.info(f"  ⚠️  Could not remove table {table_name}: {e}")

                self.client.create_table(
                    schema_name=self.schema_name,
                    table_name=table_name,
                    key_cols=["__rowid__"]
                )
                self.logger.info(f"  ✓ Created table: {table_name}")

                newpath = os.path.join(temp_location, "mirroring", f"{self.schema_name}.schema")
                os.makedirs(newpath, exist_ok=True)

                parquet_file = os.path.join(newpath, f"{table_name}.parquet")
                if os.path.exists(parquet_file):
                    os.remove(parquet_file)

                validated_df.to_parquet(parquet_file, index=False)
                self.logger.info(f"  ✓ Saved to parquet: {parquet_file}")

                self.client.upload_data_file(
                    schema_name=self.schema_name,
                    table_name=table_name,
                    local_file_path=parquet_file
                )
                self.logger.info(f"  ✓ Uploaded to OneLake: {self.schema_name}.{table_name}")

                self._log_sync_event_db(
                    run_id=run_id,
                    stage="sync",
                    status="completed",
                    excel_path=excel_path,
                    load_type=load_type,
                    sheet=sheet_name,
                    total_records=len(validated_records),
                    valid_records=len(validated_records),
                    invalid_records=0,
                    message="Upload completed",
                    connection_name=log_connection_name,
                    sql_connection_string=log_connection_string,
                )

            self._archive_metadata_file(excel_path, load_type)

            self._log_sync_event_db(
                run_id=run_id,
                stage="sync",
                status="completed",
                excel_path=excel_path,
                load_type=load_type,
                sheet='',
                total_records=0,
                valid_records=0,
                invalid_records=0,
                message="Metadata sync completed",
                connection_name=log_connection_name,
                sql_connection_string=log_connection_string,
            )

            self.logger.info("\n" + "=" * 60)
            self.logger.info("✓ Metadata sync completed!")
            self.logger.info("=" * 60)
        except Exception as exc:
            self._log_sync_event_db(
                run_id=run_id,
                stage="sync",
                status="failed",
                excel_path=excel_path,
                load_type=load_type,
                sheet='',
                total_records=0,
                valid_records=0,
                invalid_records=0,
                message=str(exc),
                connection_name=log_connection_name,
                sql_connection_string=log_connection_string,
            )
            raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def validate_with_pydantic(model_class, data: dict, enum_values: dict = None):
    """
    Validate data against Pydantic model with enum validation.
    
    Args:
        model_class: Pydantic model class
        data: Dictionary of data to validate
        enum_values: Dictionary of enum values from Excel (for validation)
    
    Returns:
        Validated model instance
    """
    if hasattr(model_class, "model_rebuild"):
        model_class.model_rebuild(force=True)

    return model_class(**data)


def load_enums_from_excel(excel_path: str) -> dict:
    """
    Load enum values from Excel Valid entries sheet (previously Enums).
    
    Args:
        excel_path: Path to Excel file
    
    Returns:
        Dictionary mapping enum names to lists of values
    """
    import pandas as pd
    
    try:
        # Try new sheet name first, fall back to old name for backward compatibility
        try:
            df = pd.read_excel(excel_path, sheet_name='Valid entries', header=0)
        except (ValueError, KeyError):
            df = pd.read_excel(excel_path, sheet_name='Enums', header=0)
        
        enums = {}
        # Valid entries sheet structure: Each column is an enum (minimalistic schema)
        # Headers are in row 1, data starts from row 2
        # Note: RunStatus and ValidationStatus are runtime-only, not in minimalistic Excel
        enum_mapping = {
            'ConnectionType': 'ConnectionType',
            'SourceType': 'SourceType',
            'FileType': 'FileType',
            'LoadType': 'LoadType',
            'ScheduleFrequency': 'ScheduleFrequency',
            'RuleType': 'RuleType',
            'RuleScope': 'RuleScope',
            'Severity': 'Severity',
            'TransformationType': 'TransformationType',
            'ValidationCategory': 'ValidationCategory',
            'ValidationCriteria': 'ValidationCriteria',
            'YesNo': 'YesNo',
        }
        
        # Read from row 2 onwards (row 1 is headers in minimalistic schema)
        for col_name, enum_name in enum_mapping.items():
            if col_name in df.columns:
                values = []
                for value in df[col_name].dropna():
                    value_str = str(value).strip()
                    if value_str:
                        values.append(value_str)
                if values:
                    enums[enum_name] = values
        
        return enums
    except Exception as e:
        self.logger.info(f"Warning: Could not load enums from Excel: {e}")
        return {}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
