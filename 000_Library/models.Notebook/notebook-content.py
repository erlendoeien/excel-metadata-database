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
Pydantic models for metadata-driven ELT pipeline metadata structure.
These models serve as the source of truth for the metadata schema and validation.
"""

from datetime import datetime
from enum import Enum
from typing import Literal, Optional
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


# Enum definitions
class ConnectionType(str, Enum):
    SQL = "SQL"
    ADLS = "ADLS"
    ADF = "ADF"
    SFTP = "SFTP"
    FTP = "FTP"
    NOTEBOOK = "NOTEBOOK"
    ORACLE = "ORACLE"
    KAGGLE_API = "KAGGLE_API"
    SHORTCUT = "SHORTCUT"
    MIRRORING = "MIRRORING"


class SourceType(str, Enum):
    ASQL_01 = "ASQL_01"
    ASQL_02 = "ASQL_02"
    ADLS_01 = "ADLS_01"
    ADF = "ADF"
    SFTP_01 = "SFTP_01"
    FTP_01 = "FTP_01"
    NOTEBOOK = "NOTEBOOK"
    ORACLE_01 = "ORACLE_01"
    KAGGLE_API = "KAGGLE_API"


class FileType(str, Enum):
    CSV = "CSV"
    Parquet = "Parquet"
    Delta = "Delta"
    JSON = "JSON"
    Excel = "Excel"


class LoadType(str, Enum):
    Full = "Full"
    Incremental = "Incremental"
    Append = "Append"


class ScheduleFrequency(str, Enum):
    Daily = "Daily"
    Weekly = "Weekly"
    Monthly = "Monthly"
    OnDemand = "OnDemand"


class RunStatus(str, Enum):
    Success = "Success"
    Failed = "Failed"
    Pending = "Pending"
    Running = "Running"


class RuleType(str, Enum):
    Completeness = "Completeness"
    Accuracy = "Accuracy"
    Consistency = "Consistency"
    Validity = "Validity"
    Timeliness = "Timeliness"


class RuleScope(str, Enum):
    Row = "Row"
    Column = "Column"
    Table = "Table"


class Severity(str, Enum):
    Critical = "Critical"
    Warning = "Warning"
    Info = "Info"


class TransformationType(str, Enum):
    Rename = "Rename"
    Cast = "Cast"
    Filter = "Filter"
    Aggregate = "Aggregate"
    Join = "Join"
    Custom = "Custom"


class ValidationCategory(str, Enum):
    Completeness = "Completeness"
    Reasonableness = "Reasonableness"


class ValidationCriteria(str, Enum):
    RecordCount = "RecordCount"
    ColumnCount = "ColumnCount"
    DataType = "DataType"
    Aggregation = "Aggregation"
    GroupBy = "GroupBy"
    Checksum = "Checksum"


class ValidationStatus(str, Enum):
    Pass = "Pass"
    Fail = "Fail"
    Pending = "Pending"


class YesNo(str, Enum):
    Yes = "Yes"
    No = "No"

# Literal types for strict validation
ConnectionTypeValue = Literal[
    "SQL",
    "ADLS",
    "ADF",
    "SFTP",
    "FTP",
    "NOTEBOOK",
    "ORACLE",
    "KAGGLE_API",
    "SHORTCUT",
    "MIRRORING",
]
SourceTypeValue = Literal[
    "ASQL_01",
    "ASQL_02",
    "ADLS_01",
    "ADF",
    "SFTP_01",
    "FTP_01",
    "NOTEBOOK",
    "ORACLE_01",
    "KAGGLE_API",
]
FileTypeValue = Literal["CSV", "Parquet", "Delta", "JSON", "Excel"]
LoadTypeValue = Literal["Full", "Incremental", "Append"]
ScheduleFrequencyValue = Literal["Daily", "Weekly", "Monthly", "OnDemand"]
RuleTypeValue = Literal["Completeness", "Accuracy", "Consistency", "Validity", "Timeliness"]
RuleScopeValue = Literal["Row", "Column", "Table"]
SeverityValue = Literal["Critical", "Warning", "Info"]
TransformationTypeValue = Literal["Rename", "Cast", "Filter", "Aggregate", "Join", "Custom"]
ValidationCategoryValue = Literal["Completeness", "Reasonableness"]
ValidationCriteriaValue = Literal[
    "RecordCount",
    "ColumnCount",
    "DataType",
    "Aggregation",
    "GroupBy",
    "Checksum",
]
YesNoValue = Literal["Yes", "No"]

# Base models
class BaseMetadataModel(BaseModel):
    """Base model with common fields"""
    model_config = ConfigDict(
        from_attributes=True,
        use_enum_values=True,
        arbitrary_types_allowed=True,
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Configuration Models (minimal template only)
class DataSource(BaseMetadataModel):
  SourceName: str = Field(..., min_length=1, max_length=100)
  SourceNamespace: str = Field(..., min_length=1, max_length=100)
  SourceType: SourceTypeValue
  SourceURL: Optional[str] = None
  ConnectionName: Optional[str] = Field(None, max_length=200)
  ConnectionType: Optional[ConnectionTypeValue] = None
  ConnectionGUID: Optional[str] = Field(None, max_length=100)
  BusinessKey: Optional[str] = Field(None, max_length=300)
  @field_validator('SourceType', 'ConnectionType')
  @classmethod
  def normalize_enum_like(cls, v):
      if v is None:
          return v
      value = str(v).strip()
      if not value:
          raise ValueError("Value cannot be empty")
      return value

class IngestControl(BaseMetadataModel):
  SourceName: str = Field(..., min_length=1, max_length=100)
  SourceSchema: Optional[str] = Field(None, max_length=100)
  SourceTable: str = Field(..., min_length=1, max_length=200)
  SourceCustomSelect: Optional[str] = Field(None, max_length=4000)
  FileType: FileTypeValue = "Parquet"
  LoadType: LoadTypeValue = "Full"
  IncrementalColumn: Optional[str] = Field(None, max_length=50)
  PrimaryKeys: str = Field(..., min_length=1, max_length=200)
  IsActive: YesNoValue = "Yes"
  ScheduleFrequency: ScheduleFrequencyValue = "Daily"
  Notes: Optional[str] = None
  BusinessKey: Optional[str] = Field(None, max_length=300)
  @field_validator('FileType', 'LoadType', 'IsActive', 'ScheduleFrequency')
  @classmethod
  def normalize_enum_like(cls, v):
      if v is None:
          return v
      value = str(v).strip()
      if not value:
          raise ValueError("Value cannot be empty")
      return value
  @field_validator('IncrementalColumn')
  @classmethod
  def validate_incremental_column(cls, v, info):
      if info.data.get('LoadType') == LoadType.Incremental and not v:
          raise ValueError('IncrementalColumn is required when LoadType is Incremental')
      return v

class DataQualityRule(BaseMetadataModel):
  IngestBusinessKey: str = Field(..., min_length=1, max_length=300)
  RuleName: str = Field(..., min_length=1, max_length=200)
  RuleType: RuleTypeValue
  RuleScope: RuleScopeValue
  ColumnName: Optional[str] = Field(None, max_length=200)
  RuleDefinition: str = Field(..., min_length=1)
  Severity: SeverityValue = "Warning"
  IsActive: YesNoValue = "Yes"
  Threshold: Optional[float] = None
  BusinessKey: Optional[str] = Field(None, max_length=300)
  @field_validator('RuleType', 'RuleScope', 'Severity', 'IsActive')
  @classmethod
  def normalize_enum_like(cls, v):
      if v is None:
          return v
      value = str(v).strip()
      if not value:
          raise ValueError("Value cannot be empty")
      return value
  @field_validator('ColumnName')
  @classmethod
  def validate_column_name(cls, v, info):
      if info.data.get('RuleScope') == RuleScope.Column and not v:
          raise ValueError('ColumnName is required when RuleScope is Column')
      return v

class TransformationRule(BaseMetadataModel):
  SourceIngestBusinessKey: str = Field(..., min_length=1, max_length=300)
  TargetSchema: str = Field(..., min_length=1, max_length=100)
  TargetTable: str = Field(..., min_length=1, max_length=200)
  TransformationType: TransformationTypeValue
  SourceColumn: str = Field(..., min_length=1, max_length=200)
  TargetColumn: str = Field(..., min_length=1, max_length=200)
  TransformationExpression: str = Field(..., min_length=1)
  ExecutionOrder: int = Field(..., ge=1)
  IsActive: YesNoValue = "Yes"
  Notes: Optional[str] = None
  BusinessKey: Optional[str] = Field(None, max_length=300)
  @field_validator('TransformationType', 'IsActive')
  @classmethod
  def normalize_enum_like(cls, v):
      if v is None:
          return v
      value = str(v).strip()
      if not value:
          raise ValueError("Value cannot be empty")
      return value

class ValidationRule(BaseMetadataModel):
  IngestBusinessKey: str = Field(..., min_length=1, max_length=300)
  ValidationCategory: ValidationCategoryValue
  ValidationScope: RuleScopeValue
  ValidationCriteria: ValidationCriteriaValue
  SourceValue: Optional[str] = None  # Expected value/threshold (configuration)
  Notes: Optional[str] = None
  BusinessKey: Optional[str] = Field(None, max_length=300)
  @field_validator('ValidationCategory', 'ValidationScope', 'ValidationCriteria')
  @classmethod
  def normalize_enum_like(cls, v):
      if v is None:
          return v
      value = str(v).strip()
      if not value:
          raise ValueError("Value cannot be empty")
      return value

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Runtime Models
# These models represent mutable execution data stored in the Audit SQL Database.

class Watermark(BaseModel):
  """Tracks incremental load state for each ingest control"""
  model_config = ConfigDict(from_attributes=True)
  WatermarkID: Optional[int] = None
  IngestControlID: int = Field(..., description="Reference to IngestControl")
  WatermarkColumn: str = Field(..., max_length=200, description="Column used for watermark")
  LastWatermarkValue: Optional[str] = Field(None, max_length=500, description="Last processed watermark value")
  LastUpdated: datetime = Field(default_factory=datetime.now)
  Notes: Optional[str] = None

class RunStat(BaseModel):
  """Execution statistics for each pipeline run"""
  model_config = ConfigDict(from_attributes=True)
  RunID: Optional[int] = None
  RunGUID: Optional[str] = Field(default_factory=lambda: str(uuid4()))
  IngestControlID: int = Field(..., description="Reference to IngestControl")
  StartTime: datetime = Field(default_factory=datetime.now)
  EndTime: Optional[datetime] = None
  Status: RunStatus = RunStatus.Pending
  RecordsProcessed: Optional[int] = None
  RecordsInserted: Optional[int] = None
  RecordsUpdated: Optional[int] = None
  RecordsFailed: Optional[int] = None
  DurationSeconds: Optional[float] = None
  ErrorMessage: Optional[str] = None
  ErrorDetails: Optional[str] = None

class RunLog(BaseModel):
  """Detailed execution logs for pipeline runs"""
  model_config = ConfigDict(from_attributes=True)
  LogID: Optional[int] = None
  RunID: int = Field(..., description="Reference to RunStat")
  Timestamp: datetime = Field(default_factory=datetime.now)
  Level: str = Field(..., max_length=20, description="Log level: INFO, WARNING, ERROR, DEBUG")
  Message: str = Field(..., max_length=1000)
  Details: Optional[str] = Field(None, max_length=4000)
  Component: Optional[str] = Field(None, max_length=100, description="Component that generated the log")

class DataQualityCheckResult(BaseModel):
  """Results of data quality checks"""
  model_config = ConfigDict(from_attributes=True)
  CheckID: Optional[int] = None
  CheckGUID: Optional[str] = Field(default_factory=lambda: str(uuid4()))
  RunID: int = Field(..., description="Reference to RunStat")
  QualityRuleID: int = Field(..., description="Reference to DataQualityRule from Excel")
  Status: ValidationStatus = ValidationStatus.Pending
  Result: Optional[str] = Field(None, max_length=1000, description="Check result details")
  RecordsChecked: Optional[int] = None
  RecordsFailed: Optional[int] = None
  FailureRate: Optional[float] = Field(None, ge=0.0, le=100.0, description="Failure rate percentage")
  CheckedAt: datetime = Field(default_factory=datetime.now)
  Details: Optional[str] = Field(None, max_length=4000)

class ValidationResult(BaseModel):
  """Results of validation checks"""
  model_config = ConfigDict(from_attributes=True)
  ResultID: Optional[int] = None
  ResultGUID: Optional[str] = Field(default_factory=lambda: str(uuid4()))
  RunID: int = Field(..., description="Reference to RunStat")
  ValidationRuleID: int = Field(..., description="Reference to ValidationRule from Excel")
  Status: ValidationStatus = ValidationStatus.Pending
  SourceValue: Optional[str] = Field(None, max_length=500, description="Expected value from rule")
  TargetValue: Optional[str] = Field(None, max_length=500, description="Actual value from execution")
  Difference: Optional[float] = None
  DifferencePercent: Optional[float] = None
  ValidatedAt: datetime = Field(default_factory=datetime.now)
  Details: Optional[str] = Field(None, max_length=4000)

class IngestControlRuntime(BaseModel):
  """Runtime state for ingest control (separate from configuration)"""
  model_config = ConfigDict(from_attributes=True)
  IngestControlID: int = Field(..., description="Reference to IngestControl from Excel")
  LastRunDate: Optional[datetime] = None
  LastRunStatus: RunStatus = RunStatus.Pending
  LastRunID: Optional[int] = Field(None, description="Reference to RunStat")
  NextScheduledRun: Optional[datetime] = None
  LastUpdated: datetime = Field(default_factory=datetime.now)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # SQL Schema Audit tables

# CELL ********************

"""
SQLAlchemy models and schema creation for Fabric SQL Database.
Creates tables for runtime data: watermarks, run stats, logs, quality checks, validation results.

These SQLAlchemy ORM models work seamlessly with Pydantic models in runtime_models.py.
To convert a SQLAlchemy instance to a Pydantic model:

    from runtime_models import Watermark
    from sql_schema import WatermarkTable
    
    # Create SQLAlchemy instance
    sql_instance = WatermarkTable(IngestControlID=1, WatermarkColumn='date')
    
    # Convert to Pydantic model
    pydantic_model = Watermark.model_validate(sql_instance)
    
    # Or create Pydantic model from dict and save to database
    pydantic_model = Watermark(IngestControlID=1, WatermarkColumn='date')
    sql_instance = WatermarkTable(**pydantic_model.model_dump(exclude_none=True))
"""

from datetime import datetime

from sqlalchemy import (
    Column,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    create_engine,
)
from sqlalchemy.dialects.mssql import UNIQUEIDENTIFIER
from sqlalchemy.orm import declarative_base

# Load environment variables

Base = declarative_base()


class WatermarkTable(Base):
    """Watermarks table for tracking incremental load state"""
    __tablename__ = 'Watermarks'
    
    WatermarkID = Column(Integer, primary_key=True, autoincrement=True)
    IngestControlID = Column(Integer, nullable=False, index=True)
    WatermarkColumn = Column(String(200), nullable=False)
    LastWatermarkValue = Column(String(500), nullable=True)
    LastUpdated = Column(DateTime, nullable=False, default=datetime.now)
    Notes = Column(Text, nullable=True)
    
    __table_args__ = (
        Index('idx_IngestControlID', 'IngestControlID'),
    )


class RunStatTable(Base):
    """Run statistics table"""
    __tablename__ = 'RunStats'
    
    RunID = Column(Integer, primary_key=True, autoincrement=True)
    RunGUID = Column(UNIQUEIDENTIFIER, nullable=False, unique=True)
    IngestControlID = Column(Integer, nullable=False, index=True)
    StartTime = Column(DateTime, nullable=False, default=datetime.now)
    EndTime = Column(DateTime, nullable=True)
    Status = Column(String(20), nullable=False, default='Pending')
    RecordsProcessed = Column(Integer, nullable=True)
    RecordsInserted = Column(Integer, nullable=True)
    RecordsUpdated = Column(Integer, nullable=True)
    RecordsFailed = Column(Integer, nullable=True)
    DurationSeconds = Column(Float, nullable=True)
    ErrorMessage = Column(String(1000), nullable=True)
    ErrorDetails = Column(Text, nullable=True)
    
    __table_args__ = (
        Index('idx_IngestControlID', 'IngestControlID'),
        Index('idx_Status', 'Status'),
        Index('idx_StartTime', 'StartTime'),
    )


class RunLogTable(Base):
    """Run logs table"""
    __tablename__ = 'RunLogs'
    
    LogID = Column(Integer, primary_key=True, autoincrement=True)
    RunID = Column(Integer, ForeignKey('RunStats.RunID'), nullable=False, index=True)
    Timestamp = Column(DateTime, nullable=False, default=datetime.now)
    Level = Column(String(20), nullable=False)
    Message = Column(String(1000), nullable=False)
    Details = Column(Text, nullable=True)
    Component = Column(String(100), nullable=True)
    
    __table_args__ = (
        Index('idx_RunID', 'RunID'),
        Index('idx_Timestamp', 'Timestamp'),
        Index('idx_Level', 'Level'),
    )


class DataQualityCheckResultTable(Base):
    """Data quality check results table"""
    __tablename__ = 'DataQualityCheckResults'
    
    CheckID = Column(Integer, primary_key=True, autoincrement=True)
    CheckGUID = Column(UNIQUEIDENTIFIER, nullable=False, unique=True)
    RunID = Column(Integer, ForeignKey('RunStats.RunID'), nullable=False, index=True)
    QualityRuleID = Column(Integer, nullable=False, index=True)
    Status = Column(String(20), nullable=False, default='Pending')
    Result = Column(String(1000), nullable=True)
    RecordsChecked = Column(Integer, nullable=True)
    RecordsFailed = Column(Integer, nullable=True)
    FailureRate = Column(Float, nullable=True)
    CheckedAt = Column(DateTime, nullable=False, default=datetime.now)
    Details = Column(Text, nullable=True)
    
    __table_args__ = (
        Index('idx_RunID', 'RunID'),
        Index('idx_QualityRuleID', 'QualityRuleID'),
        Index('idx_Status', 'Status'),
    )


class ValidationResultTable(Base):
    """Validation results table"""
    __tablename__ = 'ValidationResults'
    
    ResultID = Column(Integer, primary_key=True, autoincrement=True)
    ResultGUID = Column(UNIQUEIDENTIFIER, nullable=False, unique=True)
    RunID = Column(Integer, ForeignKey('RunStats.RunID'), nullable=False, index=True)
    ValidationRuleID = Column(Integer, nullable=False, index=True)
    Status = Column(String(20), nullable=False, default='Pending')
    SourceValue = Column(String(500), nullable=True)
    TargetValue = Column(String(500), nullable=True)
    Difference = Column(Float, nullable=True)
    DifferencePercent = Column(Float, nullable=True)
    ValidatedAt = Column(DateTime, nullable=False, default=datetime.now)
    Details = Column(Text, nullable=True)
    
    __table_args__ = (
        Index('idx_RunID', 'RunID'),
        Index('idx_ValidationRuleID', 'ValidationRuleID'),
        Index('idx_Status', 'Status'),
    )


class IngestControlRuntimeTable(Base):
    """Runtime state for ingest control"""
    __tablename__ = 'IngestControlRuntime'
    
    IngestControlID = Column(Integer, primary_key=True, index=True)
    LastRunDate = Column(DateTime, nullable=True)
    LastRunStatus = Column(String(20), nullable=False, default='Pending')
    LastRunID = Column(Integer, ForeignKey('RunStats.RunID'), nullable=True)
    NextScheduledRun = Column(DateTime, nullable=True)
    LastUpdated = Column(DateTime, nullable=False, default=datetime.now)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def create_schema(connection_string: str):
    """
    Create all tables in Fabric SQL Database.
    
    Args:
        connection_string: SQL connection string for Fabric SQL Database
    
    Returns:
        SQLAlchemy engine instance
    """
    engine = create_engine(connection_string)
    
    # Create all tables
    Base.metadata.create_all(engine)
    
    print("✓ SQL schema created successfully")
    return engine

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
