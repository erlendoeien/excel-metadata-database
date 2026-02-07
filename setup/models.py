"""
Pydantic models for metadata-driven ELT pipeline metadata structure.
These models serve as the source of truth for the metadata schema and validation.
"""

from datetime import datetime
from enum import Enum
from typing import Annotated, Optional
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


# Base models
class BaseMetadataModel(BaseModel):
    """Base model with common fields"""
    model_config = ConfigDict(from_attributes=True, use_enum_values=True, arbitrary_types_allowed=True)


# Connection model
class Connection(BaseMetadataModel):
    ConnectionID: Optional[int] = None
    ConnectionGUID: Optional[str] = Field(default_factory=lambda: str(uuid4()))
    ConnectionName: str = Field(..., min_length=1, max_length=200)
    ConnectionType: Annotated[ConnectionType, Field()]
    GatewayType: Optional[str] = Field(None, max_length=50)
    DatasourceReference: Optional[str] = None
    IsActive: Annotated[YesNo, Field(default="Yes")]
    CreatedDate: Optional[datetime] = Field(default_factory=datetime.now)
    LastModified: Optional[datetime] = Field(default_factory=datetime.now)
    Notes: Optional[str] = None

    @property
    def CompositeKey(self) -> str:
        return f"{self.ConnectionName}|{self.ConnectionType.value}"


# DataSource model
class DataSource(BaseMetadataModel):
    DataSourceID: Optional[int] = None
    DataSourceGUID: Optional[str] = Field(default_factory=lambda: str(uuid4()))
    ConnectionID: int
    ConnectionName: Optional[str] = None  # Populated via lookup
    SourceName: str = Field(..., min_length=1, max_length=100)
    SourceNamespace: str = Field(..., min_length=1, max_length=100)
    SourceType: Annotated[SourceType, Field()]
    SourceURL: Optional[str] = None
    IsActive: Annotated[YesNo, Field(default="Yes")]
    Description: Optional[str] = Field(None, max_length=200)
    CreatedDate: Optional[datetime] = Field(default_factory=datetime.now)
    LastModified: Optional[datetime] = Field(default_factory=datetime.now)

    @property
    def CompositeKey(self) -> str:
        return f"{self.SourceName}|{self.SourceNamespace}"


# IngestControl model (Configuration only - no runtime fields)
class IngestControl(BaseMetadataModel):
    IngestControlID: Optional[int] = None
    IngestControlGUID: Optional[str] = Field(default_factory=lambda: str(uuid4()))
    DataSourceID: int
    DataSourceName: Optional[str] = None  # Populated via lookup
    SourceSchema: Optional[str] = Field(None, max_length=100)
    SourceTable: str = Field(..., min_length=1, max_length=200)
    SourceCustomSelect: Optional[str] = Field(None, max_length=4000)
    LakehouseName: str = Field(..., min_length=1, max_length=100)
    LandingZonePath: str = Field(..., min_length=1, max_length=500)
    FileName: str = Field(..., min_length=1, max_length=200)
    FileType: Annotated[FileType, Field(default="Parquet")]
    LoadType: Annotated[LoadType, Field(default="Full")]
    IncrementalColumn: Optional[str] = Field(None, max_length=50)
    PrimaryKeys: str = Field(..., min_length=1, max_length=200)
    IsActive: Annotated[YesNo, Field(default="Yes")]
    ScheduleFrequency: Annotated[ScheduleFrequency, Field(default="Daily")]
    Notes: Optional[str] = None
    # Note: LastRunDate and LastRunStatus are in SQL Database (runtime data)

    @field_validator('IncrementalColumn')
    @classmethod
    def validate_incremental_column(cls, v, info):
        if info.data.get('LoadType') == LoadType.Incremental and not v:
            raise ValueError('IncrementalColumn is required when LoadType is Incremental')
        return v

    @property
    def CompositeKey(self) -> str:
        return f"{self.DataSourceName}|{self.SourceTable}|{self.FileName}"


# DataQualityRule model
class DataQualityRule(BaseMetadataModel):
    QualityRuleID: Optional[int] = None
    QualityRuleGUID: Optional[str] = Field(default_factory=lambda: str(uuid4()))
    IngestControlID: int
    RuleName: str = Field(..., min_length=1, max_length=200)
    RuleType: Annotated[RuleType, Field()]
    RuleScope: Annotated[RuleScope, Field()]
    ColumnName: Optional[str] = Field(None, max_length=200)
    RuleDefinition: str = Field(..., min_length=1)
    Severity: Severity = Severity.Warning
    IsActive: YesNo = YesNo.Yes
    Threshold: Optional[float] = None

    @field_validator('ColumnName')
    @classmethod
    def validate_column_name(cls, v, info):
        if info.data.get('RuleScope') == RuleScope.Column and not v:
            raise ValueError('ColumnName is required when RuleScope is Column')
        return v


# TransformationRule model
class TransformationRule(BaseMetadataModel):
    TransformationID: Optional[int] = None
    TransformationGUID: Optional[str] = Field(default_factory=lambda: str(uuid4()))
    SourceIngestControlID: int
    TargetSchema: str = Field(..., min_length=1, max_length=100)
    TargetTable: str = Field(..., min_length=1, max_length=200)
    TransformationType: Annotated[TransformationType, Field()]
    SourceColumn: str = Field(..., min_length=1, max_length=200)
    TargetColumn: str = Field(..., min_length=1, max_length=200)
    TransformationExpression: str = Field(..., min_length=1)
    ExecutionOrder: int = Field(..., ge=1)
    IsActive: Annotated[YesNo, Field(default="Yes")]
    Notes: Optional[str] = None


# ValidationRule model (Configuration only - no runtime fields)
class ValidationRule(BaseMetadataModel):
    ValidationRuleID: Optional[int] = None
    ValidationRuleGUID: Optional[str] = Field(default_factory=lambda: str(uuid4()))
    IngestControlID: int
    ValidationCategory: Annotated[ValidationCategory, Field()]
    ValidationScope: Annotated[RuleScope, Field()]
    ValidationCriteria: Annotated[ValidationCriteria, Field()]
    SourceValue: Optional[str] = None  # Expected value/threshold (configuration)
    Notes: Optional[str] = None
    # Note: TargetValue, Status, LastRunDate are in SQL Database (runtime data)
    # Note: TargetValue, Status, LastRunDate are in SQL Database (runtime data)
