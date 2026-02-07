"""
Minimalistic Excel metadata workbook generator for Microsoft Fabric ELT pipeline.
Creates a simplified Excel workbook with one sheet per layer, no GUIDs, but keeps concats.
"""

from typing import List

from models import (ConnectionType, DataQualityRule, FileType, LoadType,
                    RuleScope, RuleType, ScheduleFrequency, Severity,
                    SourceType, TransformationRule, TransformationType,
                    ValidationCategory, ValidationCriteria, ValidationRule,
                    YesNo)
from openpyxl import Workbook
from openpyxl.comments import Comment
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter, range_boundaries
from openpyxl.workbook.defined_name import DefinedName
from openpyxl.worksheet.datavalidation import DataValidation
from openpyxl.worksheet.table import Table, TableStyleInfo


class MinimalExcelMetadataGenerator:
    """Generates minimalistic Excel workbook with metadata structure for ELT pipeline"""
    
    def __init__(self, enable_validation=True):
        """
        Initialize the Excel metadata generator.
        
        Args:
            enable_validation: If False, skip data validation (dropdowns). Default True.
        """
        self.wb = Workbook()
        self.wb.remove(self.wb.active)  # Remove default sheet
        self.enable_validation = enable_validation
        
        # Color scheme
        self.colors = {
            'header': '366092',
            'light_gray': 'F2F2F2',
        }
        
        # Enum values for data validation
        self.enums = {
            'ConnectionType': [e.value for e in ConnectionType],
            'SourceType': [e.value for e in SourceType],
            'FileType': [e.value for e in FileType],
            'LoadType': [e.value for e in LoadType],
            'ScheduleFrequency': [e.value for e in ScheduleFrequency],
            'RuleType': [e.value for e in RuleType],
            'RuleScope': [e.value for e in RuleScope],
            'Severity': [e.value for e in Severity],
            'TransformationType': [e.value for e in TransformationType],
            'ValidationCategory': [e.value for e in ValidationCategory],
            'ValidationCriteria': [e.value for e in ValidationCriteria],
            'YesNo': [e.value for e in YesNo],
        }
        
        # Business key column definitions for each sheet
        # Each entry defines which columns should be concatenated to form the business key
        self.business_key_columns = {
            'Sources': ['SourceName'],
            'Ingest': ['SourceName', 'SourceSchema', 'SourceTable'],
            'Data Quality Rules': ['RuleName', 'IngestBusinessKey'],  # RuleName + BusinessKey from Ingest
            'Standardise Columns': ['SourceIngestBusinessKey', 'TargetSchema', 'TargetTable', 'TransformationType'],
            'Validation Rules': ['IngestBusinessKey', 'ValidationCategory', 'ValidationScope', 'ValidationCriteria'],
        }
    
    def _build_business_key_formula(self, sheet_name: str, columns: List[str], separator: str = " - ") -> str:
        """
        Build a CONCAT formula for business key using [@ColumnName] syntax.
        
        Args:
            sheet_name: Name of the sheet (for reference)
            columns: List of column names to concatenate
            separator: Separator between columns (default: "-")
        
        Returns:
            Excel formula string
        """
        # Build formula parts with [@ColumnName] syntax
        formula_parts = []
        for i, col in enumerate(columns):
            if i > 0:
                formula_parts.append(f'"{separator}"')
            formula_parts.append(f'[@{col}]')
        print(f'=CONCAT({";".join(formula_parts)})')
        return f'=CONCAT({";".join(formula_parts)})'
    
    def _create_named_range(self, name: str, sheet_name: str, range_ref: str):
        """Create or update a named range (supports both cell ranges and table column references)"""
        # Remove existing name if present to avoid duplicates
        if name in self.wb.defined_names:
            del self.wb.defined_names[name]
        
        # If range_ref is a table column reference (contains '['), use it directly without sheet name
        # Otherwise, prepend sheet name for cell range references
        if '[' in range_ref:
            # Table column reference like "tblValidEntries[ConnectionType]" - no sheet name needed
            attr_text = range_ref
        else:
            # Cell range reference - prepend sheet name
            attr_text = f"{sheet_name}!{range_ref}"
        
        # Create new named range
        self.wb.defined_names[name] = DefinedName(name=name, attr_text=attr_text)
    
    def create_enums_sheet(self):
        """Create Valid entries sheet as a table with named ranges using table column references"""
        ws = self.wb.create_sheet("Valid entries", 6)  # Last sheet
        
        # Headers in row 1
        enum_mapping = {
            'A': 'ConnectionType',
            'B': 'SourceType',
            'C': 'FileType',
            'D': 'LoadType',
            'E': 'ScheduleFrequency',
            'F': 'RuleType',
            'G': 'RuleScope',
            'H': 'Severity',
            'I': 'TransformationType',
            'J': 'ValidationCategory',
            'K': 'ValidationCriteria',
            'L': 'YesNo',
        }
        
        # Write headers in row 1
        headers = []
        for col_letter, enum_name in enum_mapping.items():
            ws[f'{col_letter}1'] = enum_name
            ws[f'{col_letter}1'].font = Font(bold=True, color='FFFFFF')
            ws[f'{col_letter}1'].fill = PatternFill(start_color=self.colors['header'], end_color=self.colors['header'], fill_type='solid')
            headers.append(enum_name)
        
        # Write values starting from row 2
        max_row = 1
        for col_letter, enum_name in enum_mapping.items():
            values = self.enums.get(enum_name, [])
            for i, value in enumerate(values, start=2):
                ws[f'{col_letter}{i}'] = value
            if values:
                max_row = max(max_row, len(values) + 1)
        
        # Create table
        table = Table(displayName="tblValidEntries", ref=f"A1:{get_column_letter(len(headers))}{max_row}")
        style = TableStyleInfo(name="TableStyleMedium9", showFirstColumn=False,
                               showLastColumn=False, showRowStripes=True, showColumnStripes=False)
        table.tableStyleInfo = style
        ws.add_table(table)
        
        # Create named ranges using table column references
        for enum_name in enum_mapping.values():
            # Use table column reference format: tblValidEntries[ColumnName]
            self._create_named_range(enum_name, "Valid entries", f"tblValidEntries[{enum_name}]")
        
        # Adjust column widths
        for col in ['A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L']:
            ws.column_dimensions[col].width = 20
        
        # Lock the entire Valid entries sheet (all cells are locked by default)
        ws.protection.sheet = True
        ws.protection.enable()
    
    def create_data_sources_sheet(self, ingest_controls: List[dict]):
        """Create minimal Sources sheet for cross-reference validation"""
        ws = self.wb.create_sheet("Sources", 1)  # Second sheet
        
        # Extract unique data sources from ingest controls
        data_sources = {}
        for ic in ingest_controls:
            key = (ic.get('SourceName'), ic.get('SourceNamespace'))
            if key not in data_sources:
                data_sources[key] = {
                    'SourceName': ic.get('SourceName'),
                    'SourceNamespace': ic.get('SourceNamespace'),
                    'SourceType': ic.get('SourceType'),
                    'SourceURL': ic.get('SourceURL'),
                    'ConnectionName': ic.get('ConnectionName'),
                    'ConnectionType': ic.get('ConnectionType'),
                }
        
        # Business key is last column to ensure all columns exist before formula calculation
        business_key_cols = self.business_key_columns['Sources']
        headers = ["SourceName", "SourceNamespace", "SourceType", "SourceURL", "ConnectionName", "ConnectionType", "BusinessKey"]
        
        # Column header descriptions/comments
        header_comments = {
            "SourceName": "Unique name for the data source (used in Ingest)",
            "SourceNamespace": "Logical grouping or namespace for organizing sources",
            "SourceType": "Type of data source (SQL, ADLS, KAGGLE_API, etc.)",
            "SourceURL": "Connection string, URL, or path to the data source",
            "ConnectionName": "Name of the connection configuration",
            "ConnectionType": "Type of connection (SQL, ADLS, SHORTCUT, MIRRORING, etc.)",
            "BusinessKey": "Unique business key for this data source (auto-calculated)"
        }
        
        # Write headers with comments
        for col, header in enumerate(headers, start=1):
            cell = ws.cell(row=1, column=col, value=header)
            cell.font = Font(bold=True, color='FFFFFF')
            cell.fill = PatternFill(start_color=self.colors['header'], end_color=self.colors['header'], fill_type='solid')
            cell.alignment = Alignment(horizontal='center', vertical='center')
            
            # Add comment/note to header
            if header in header_comments:
                cell.comment = Comment(header_comments[header], "Metadata Generator")
                cell.comment.width = 300
                cell.comment.height = 100
        
        # Write data (BusinessKey will be set via formula after table creation)
        for row_idx, (key, ds) in enumerate(data_sources.items(), start=2):
            ws.cell(row=row_idx, column=1, value=ds['SourceName'])
            ws.cell(row=row_idx, column=2, value=ds['SourceNamespace'])
            ws.cell(row=row_idx, column=3, value=ds['SourceType'])
            ws.cell(row=row_idx, column=4, value=ds['SourceURL'])
            ws.cell(row=row_idx, column=5, value=ds['ConnectionName'])
            ws.cell(row=row_idx, column=6, value=ds['ConnectionType'])
            # BusinessKey will be set via formula after table creation
        
        # Create table
        table = Table(displayName="tblDataSources", ref=f"A1:{get_column_letter(len(headers))}{len(data_sources)+1}")
        style = TableStyleInfo(name="TableStyleMedium9", showFirstColumn=False,
                               showLastColumn=False, showRowStripes=True, showColumnStripes=False)
        table.tableStyleInfo = style
        ws.add_table(table)
        
        # Set BusinessKey formula using business key columns
        business_key_col = len(headers)
        business_key_formula = self._build_business_key_formula('Sources', business_key_cols)
        for row_idx in range(2, len(data_sources) + 2):
            ws.cell(row=row_idx, column=business_key_col, value=business_key_formula)
        
        # Create named ranges using table column references
        if len(data_sources) > 0:
            # Named range for SourceName column
            self._create_named_range("DataSourceNames", "Sources", "tblDataSources[SourceName]")
            # Named range for BusinessKey column
            self._create_named_range("DataSourceBusinessKeys", "Sources", "tblDataSources[BusinessKey]")
        
        # Data validation using table column references
        if self.enable_validation:
            min_col, min_row, max_col, max_row = range_boundaries(table.ref)
            data_start_row = min_row + 1
            data_end_row = max_row
            safe_extension_end = max(data_end_row + 10000, data_end_row + 1)
            
            def get_col_for_header(header_name):
                try:
                    idx = headers.index(header_name)
                    return get_column_letter(min_col + idx)
                except ValueError:
                    return None
            
            # SourceType - enum validation using table column reference
            source_type_col = get_col_for_header("SourceType")
            if source_type_col:
                dv_sourcetype = DataValidation(
                    type="list",
                    formula1="=SourceType",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Source Type",
                    error="SourceType must be one of the valid enum values (ASQL_01, ASQL_02, ADLS_01, etc.).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_sourcetype)
                dv_sourcetype.add(f"{source_type_col}{data_start_row}:{source_type_col}{data_end_row}")
                dv_sourcetype.add(f"{source_type_col}{data_end_row+1}:{source_type_col}{safe_extension_end}")
            
            # ConnectionType - enum validation using table column reference
            conn_type_col = get_col_for_header("ConnectionType")
            if conn_type_col:
                dv_conntype = DataValidation(
                    type="list",
                    formula1="=ConnectionType",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Connection Type",
                    error="ConnectionType must be one of the valid enum values (SQL, ADLS, SHORTCUT, MIRRORING, etc.).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_conntype)
                dv_conntype.add(f"{conn_type_col}{data_start_row}:{conn_type_col}{data_end_row}")
                dv_conntype.add(f"{conn_type_col}{data_end_row+1}:{conn_type_col}{safe_extension_end}")
        
        # Adjust column widths
        for col in range(1, len(headers) + 1):
            ws.column_dimensions[get_column_letter(col)].width = 18
    
    def create_ingest_control_sheet(self, ingest_controls: List[dict]):
        """Create Ingest sheet with denormalized data source fields - no GUIDs"""
        ws = self.wb.create_sheet("Ingest", 2)  # Third sheet
        
        # Headers - only SourceName from data source (other fields are in Sources sheet)
        # BusinessKey is last to ensure all columns exist before formula calculation
        business_key_cols = self.business_key_columns['Ingest']
        headers = [
            "SourceName",
            "SourceSchema", "SourceTable", "SourceCustomSelect",
            "FileType", "LoadType", "IncrementalColumn",
            "PrimaryKeys", "IsActive", "ScheduleFrequency", "Notes", "BusinessKey"
        ]
        
        # Column header descriptions/comments (based on IngestControl model)
        header_comments = {
            "SourceName": "Unique name for the data source (must exist in Sources sheet). Used to reference the data source.",
            "SourceSchema": "Schema name in the source system. Optional but recommended for database sources.",
            "SourceTable": "Table name in the source system. Required field identifying the source table.",
            "SourceCustomSelect": "Custom SQL SELECT statement (optional). Use for filtering or transforming source data before ingestion.",
            "FileType": "Type of file format (CSV, Parquet, Delta, JSON, Excel). Default: Parquet.",
            "LoadType": "Type of load operation (Full, Incremental, Append). Default: Full.",
            "IncrementalColumn": "Column name used for incremental loads. Required when LoadType is Incremental.",
            "PrimaryKeys": "Comma-separated list of primary key columns. Used for deduplication and updates.",
            "IsActive": "Whether this ingest control is currently active (Yes/No). Default: Yes.",
            "ScheduleFrequency": "How often to run this ingest (Daily, Weekly, Monthly, OnDemand). Default: Daily.",
            "Notes": "Additional notes or documentation for this ingest control.",
            "BusinessKey": "Unique business key for this ingest control (auto-calculated). Format: SourceName-SourceSchema-SourceTable."
        }
        
        # Write headers with comments
        for col, header in enumerate(headers, start=1):
            cell = ws.cell(row=1, column=col, value=header)
            cell.font = Font(bold=True, color='FFFFFF')
            cell.fill = PatternFill(start_color=self.colors['header'], end_color=self.colors['header'], fill_type='solid')
            cell.alignment = Alignment(horizontal='center', vertical='center')
            
            # Add comment/note to header
            if header in header_comments:
                cell.comment = Comment(header_comments[header], "Metadata Generator")
                cell.comment.width = 300
                cell.comment.height = 100
        
        # Write data (BusinessKey will be set via formula after table creation)
        for row_idx, ic in enumerate(ingest_controls, start=2):
            ws.cell(row=row_idx, column=1, value=ic.get('SourceName'))
            # BusinessKey will be set via formula after table creation (last column)
            ws.cell(row=row_idx, column=2, value=ic.get('SourceSchema'))
            ws.cell(row=row_idx, column=3, value=ic.get('SourceTable'))
            ws.cell(row=row_idx, column=4, value=ic.get('SourceCustomSelect'))
            ws.cell(row=row_idx, column=5, value=ic.get('FileType'))
            ws.cell(row=row_idx, column=6, value=ic.get('LoadType'))
            ws.cell(row=row_idx, column=7, value=ic.get('IncrementalColumn'))
            ws.cell(row=row_idx, column=8, value=ic.get('PrimaryKeys'))
            ws.cell(row=row_idx, column=9, value=ic.get('IsActive'))
            ws.cell(row=row_idx, column=10, value=ic.get('ScheduleFrequency'))
            ws.cell(row=row_idx, column=11, value=ic.get('Notes'))
        
        # Create table
        table = Table(displayName="tblIngestControl", ref=f"A1:{get_column_letter(len(headers))}{len(ingest_controls)+1}")
        style = TableStyleInfo(name="TableStyleMedium9", showFirstColumn=False,
                               showLastColumn=False, showRowStripes=True, showColumnStripes=False)
        table.tableStyleInfo = style
        ws.add_table(table)
        
        # Set BusinessKey formula using business key columns
        business_key_col = len(headers)
        business_key_formula = self._build_business_key_formula('Ingest', business_key_cols)
        for row_idx in range(2, len(ingest_controls) + 2):
            ws.cell(row=row_idx, column=business_key_col, value=business_key_formula)
        
        # Create named ranges using table column references
        if len(ingest_controls) > 0:
            self._create_named_range("IngestBusinessKeys", "Ingest", "tblIngestControl[BusinessKey]")
        
        # Data validation using named ranges and multiple rules
        if self.enable_validation:
            # Get table boundaries for applying validation
            min_col, min_row, max_col, max_row = range_boundaries(table.ref)
            data_start_row = min_row + 1
            data_end_row = max_row
            safe_extension_end = max(data_end_row + 10000, data_end_row + 1)
            
            # Helper function to get column letter for a header
            def get_col_for_header(header_name):
                try:
                    idx = headers.index(header_name)
                    return get_column_letter(min_col + idx)
                except ValueError:
                    return None
            
            # SourceName - cross-reference validation (must exist in Sources)
            source_name_col = get_col_for_header("SourceName")
            if source_name_col:
                # List validation from Sources using table column reference
                dv_sourcename = DataValidation(
                    type="list",
                    formula1="=DataSourceNames",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Source",
                    error="SourceName must exist in Sources sheet.",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_sourcename)
                dv_sourcename.add(f"{source_name_col}{data_start_row}:{source_name_col}{data_end_row}")
                dv_sourcename.add(f"{source_name_col}{data_end_row+1}:{source_name_col}{safe_extension_end}")
            
            # BusinessKey - dropdown validation
            business_key_col = get_col_for_header("BusinessKey")
            if business_key_col:
                dv_businesskey = DataValidation(
                    type="list",
                    formula1="=IngestBusinessKeys",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Business Key",
                    error="BusinessKey must match a valid SourceName-SourceSchema-SourceTable combination.",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_businesskey)
                dv_businesskey.add(f"{business_key_col}{data_start_row}:{business_key_col}{data_end_row}")
                dv_businesskey.add(f"{business_key_col}{data_end_row+1}:{business_key_col}{safe_extension_end}")
            
            # FileType - enum validation using table column reference
            file_type_col = get_col_for_header("FileType")
            if file_type_col:
                dv_filetype = DataValidation(
                    type="list",
                    formula1="=FileType",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid File Type",
                    error="FileType must be one of the valid enum values (CSV, Parquet, Delta, JSON, Excel).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_filetype)
                dv_filetype.add(f"{file_type_col}{data_start_row}:{file_type_col}{data_end_row}")
                dv_filetype.add(f"{file_type_col}{data_end_row+1}:{file_type_col}{safe_extension_end}")
            
            # LoadType - enum validation using table column reference
            load_type_col = get_col_for_header("LoadType")
            if load_type_col:
                dv_loadtype = DataValidation(
                    type="list",
                    formula1="=LoadType",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Load Type",
                    error="LoadType must be one of the valid enum values (Full, Incremental, Append).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_loadtype)
                dv_loadtype.add(f"{load_type_col}{data_start_row}:{load_type_col}{data_end_row}")
                dv_loadtype.add(f"{load_type_col}{data_end_row+1}:{load_type_col}{safe_extension_end}")
            
            # ScheduleFrequency - enum validation using table column reference
            sched_freq_col = get_col_for_header("ScheduleFrequency")
            if sched_freq_col:
                dv_sched = DataValidation(
                    type="list",
                    formula1="=ScheduleFrequency",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Schedule Frequency",
                    error="ScheduleFrequency must be one of the valid enum values (Daily, Weekly, Monthly, OnDemand).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_sched)
                dv_sched.add(f"{sched_freq_col}{data_start_row}:{sched_freq_col}{data_end_row}")
                dv_sched.add(f"{sched_freq_col}{data_end_row+1}:{sched_freq_col}{safe_extension_end}")
            
            # IsActive - enum validation using table column reference
            is_active_col = get_col_for_header("IsActive")
            if is_active_col:
                dv_yesno = DataValidation(
                    type="list",
                    formula1="=YesNo",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Yes/No Value",
                    error="Value must be either 'Yes' or 'No'.",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_yesno)
                dv_yesno.add(f"{is_active_col}{data_start_row}:{is_active_col}{data_end_row}")
                dv_yesno.add(f"{is_active_col}{data_end_row+1}:{is_active_col}{safe_extension_end}")
            
            # Custom validation: Prevent duplicate business keys (SourceName|SourceSchema|SourceTable)
            # This is handled via custom formula validation in the data quality rules sheet
            # where we validate the BusinessKey column
        
        # Adjust column widths
        for col in range(1, len(headers) + 1):
            ws.column_dimensions[get_column_letter(col)].width = 18
    
    def create_data_quality_rules_sheet(self, rules: List[DataQualityRule], ingest_controls: List[dict]):
        """Create Data Quality Rules sheet with business key validation"""
        ws = self.wb.create_sheet("Data Quality Rules", 5)  # Sixth sheet
        
        # BusinessKey is last to ensure all columns exist before formula calculation
        business_key_cols = self.business_key_columns['Data Quality Rules']
        headers = [
            "IngestBusinessKey", "RuleName",
            "RuleType", "RuleScope", "ColumnName", "RuleDefinition",
            "Severity", "IsActive", "Threshold", "BusinessKey"
        ]
        
        # Column header descriptions/comments
        header_comments = {
            "IngestBusinessKey": "Business key of the Ingest record this rule applies to (from Ingest sheet)",
            "RuleName": "Descriptive name for this quality rule",
            "RuleType": "Type of quality check (Completeness, Accuracy, Consistency, etc.)",
            "RuleScope": "Scope of the rule (Column, Row, Table, etc.)",
            "ColumnName": "Name of the column this rule applies to (if RuleScope is Column)",
            "RuleDefinition": "SQL or expression defining the quality check (e.g., 'NOT NULL', '> 0')",
            "Severity": "Severity level if rule fails (Critical, High, Medium, Low)",
            "IsActive": "Whether this rule is currently active (Yes/No)",
            "Threshold": "Numeric threshold value for the rule (if applicable)"
        }
        
        # Write headers with comments
        for col, header in enumerate(headers, start=1):
            cell = ws.cell(row=1, column=col, value=header)
            cell.font = Font(bold=True, color='FFFFFF')
            cell.fill = PatternFill(start_color=self.colors['header'], end_color=self.colors['header'], fill_type='solid')
            cell.alignment = Alignment(horizontal='center', vertical='center')
            
            # Add comment/note to header
            if header in header_comments:
                cell.comment = Comment(header_comments[header], "Metadata Generator")
                cell.comment.width = 300
                cell.comment.height = 100
        
        # Write data (BusinessKey will be set via formula after table creation)
        # Note: IngestBusinessKey should be selected from dropdown (not auto-populated from sample data)
        for row_idx, rule in enumerate(rules, start=2):
            # IngestBusinessKey will be left empty - user must select from dropdown
            # If sample data has IngestControlID, we could look it up, but for now leave empty
            ws.cell(row=row_idx, column=2, value=rule.RuleName)
            ws.cell(row=row_idx, column=3, value=rule.RuleType)
            ws.cell(row=row_idx, column=4, value=rule.RuleScope)
            ws.cell(row=row_idx, column=5, value=rule.ColumnName)
            ws.cell(row=row_idx, column=6, value=rule.RuleDefinition)
            ws.cell(row=row_idx, column=7, value=rule.Severity)
            ws.cell(row=row_idx, column=8, value=rule.IsActive)
            ws.cell(row=row_idx, column=9, value=rule.Threshold)
            # BusinessKey will be set via formula after table creation
        
        # Create table
        table = Table(displayName="tblDataQualityRules", ref=f"A1:{get_column_letter(len(headers))}{len(rules)+1}")
        style = TableStyleInfo(name="TableStyleMedium9", showFirstColumn=False,
                               showLastColumn=False, showRowStripes=True, showColumnStripes=False)
        table.tableStyleInfo = style
        ws.add_table(table)
        
        # Set BusinessKey formula using business key columns
        # Business key is RuleName + IngestBusinessKey (user selects IngestBusinessKey from dropdown)
        business_key_col = len(headers)
        business_key_formula = self._build_business_key_formula('Data Quality Rules', business_key_cols)
        for row_idx in range(2, len(rules) + 2):
            ws.cell(row=row_idx, column=business_key_col, value=business_key_formula)
        
        # Create named ranges using table column references
        if len(rules) > 0:
            # BusinessKey is already created in Ingest sheet
            pass
        
        # Data validation using named ranges
        if self.enable_validation:
            min_col, min_row, max_col, max_row = range_boundaries(table.ref)
            data_start_row = min_row + 1
            data_end_row = max_row
            safe_extension_end = max(data_end_row + 10000, data_end_row + 1)
            
            def get_col_for_header(header_name):
                try:
                    idx = headers.index(header_name)
                    return get_column_letter(min_col + idx)
                except ValueError:
                    return None
            
            # IngestBusinessKey - dropdown from Ingest sheet using table column reference
            ingest_bk_col = get_col_for_header("IngestBusinessKey")
            if ingest_bk_col:
                dv_ingest = DataValidation(
                    type="list",
                    formula1="=IngestBusinessKeys",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Ingest Business Key",
                    error="IngestBusinessKey must exist in Ingest sheet.",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_ingest)
                dv_ingest.add(f"{ingest_bk_col}{data_start_row}:{ingest_bk_col}{data_end_row}")
                dv_ingest.add(f"{ingest_bk_col}{data_end_row+1}:{ingest_bk_col}{safe_extension_end}")
            
            # RuleType - enum validation using table column reference
            rule_type_col = get_col_for_header("RuleType")
            if rule_type_col:
                dv_ruletype = DataValidation(
                    type="list",
                    formula1="=RuleType",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Rule Type",
                    error="RuleType must be one of the valid enum values (Completeness, Accuracy, Consistency, Validity, Timeliness).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_ruletype)
                dv_ruletype.add(f"{rule_type_col}{data_start_row}:{rule_type_col}{data_end_row}")
                dv_ruletype.add(f"{rule_type_col}{data_end_row+1}:{rule_type_col}{safe_extension_end}")
            
            # RuleScope - enum validation using table column reference
            rule_scope_col = get_col_for_header("RuleScope")
            if rule_scope_col:
                dv_scope = DataValidation(
                    type="list",
                    formula1="=RuleScope",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Rule Scope",
                    error="RuleScope must be one of the valid enum values (Row, Column, Table).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_scope)
                dv_scope.add(f"{rule_scope_col}{data_start_row}:{rule_scope_col}{data_end_row}")
                dv_scope.add(f"{rule_scope_col}{data_end_row+1}:{rule_scope_col}{safe_extension_end}")
            
            # Severity - enum validation using table column reference
            severity_col = get_col_for_header("Severity")
            if severity_col:
                dv_severity = DataValidation(
                    type="list",
                    formula1="=Severity",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Severity",
                    error="Severity must be one of the valid enum values (Critical, Warning, Info).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_severity)
                dv_severity.add(f"{severity_col}{data_start_row}:{severity_col}{data_end_row}")
                dv_severity.add(f"{severity_col}{data_end_row+1}:{severity_col}{safe_extension_end}")
            
            # IsActive - enum validation using table column reference
            is_active_col = get_col_for_header("IsActive")
            if is_active_col:
                dv_yesno = DataValidation(
                    type="list",
                    formula1="=YesNo",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Yes/No Value",
                    error="Value must be either 'Yes' or 'No'.",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_yesno)
                dv_yesno.add(f"{is_active_col}{data_start_row}:{is_active_col}{data_end_row}")
                dv_yesno.add(f"{is_active_col}{data_end_row+1}:{is_active_col}{safe_extension_end}")
            
            # Threshold - numeric validation (if applicable)
            threshold_col = get_col_for_header("Threshold")
            if threshold_col:
                dv_threshold = DataValidation(
                    type="decimal",
                    operator="greaterThanOrEqual",
                    formula1=0,
                    allow_blank=False,
                    errorTitle="Invalid Threshold",
                    error="Threshold must be a number >= 0.",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_threshold)
                dv_threshold.add(f"{threshold_col}{data_start_row}:{threshold_col}{data_end_row}")
                dv_threshold.add(f"{threshold_col}{data_end_row+1}:{threshold_col}{safe_extension_end}")
        
        # Adjust column widths
        for col in range(1, len(headers) + 1):
            ws.column_dimensions[get_column_letter(col)].width = 20
    
    def create_transformation_rules_sheet(self, rules: List[TransformationRule], ingest_controls: List[dict]):
        """Create Standardise Columns sheet (Layer 5) - no GUIDs"""
        ws = self.wb.create_sheet("Standardise Columns", 4)  # Fifth sheet
        
        # BusinessKey is last to ensure all columns exist before formula calculation
        business_key_cols = self.business_key_columns['Standardise Columns']
        headers = [
            "SourceIngestBusinessKey", "TargetSchema",
            "TargetTable", "TransformationType", "SourceColumn", "TargetColumn",
            "TransformationExpression", "ExecutionOrder", "IsActive", "Notes", "BusinessKey"
        ]
        
        # Column header descriptions/comments (based on TransformationRule model)
        header_comments = {
            "SourceIngestBusinessKey": "Business key of the source Ingest record (from Ingest sheet). Select from dropdown.",
            "TargetSchema": "Target schema name where transformed data will be stored. Required field.",
            "TargetTable": "Target table name for the transformed data. Required field.",
            "TransformationType": "Type of transformation (Rename, Cast, Filter, Aggregate, Join, Custom). Required field.",
            "SourceColumn": "Name of the source column to transform. Required field.",
            "TargetColumn": "Name of the target column after transformation. Required field.",
            "TransformationExpression": "SQL expression or formula for the transformation. Required field.",
            "ExecutionOrder": "Order in which transformations are applied (1, 2, 3, etc.). Must be >= 1. Required field.",
            "IsActive": "Whether this transformation is currently active (Yes/No). Default: Yes.",
            "Notes": "Additional notes or documentation for this transformation.",
            "BusinessKey": "Unique business key for this transformation rule (auto-calculated)."
        }
        
        # Write headers with comments
        for col, header in enumerate(headers, start=1):
            cell = ws.cell(row=1, column=col, value=header)
            cell.font = Font(bold=True, color='FFFFFF')
            cell.fill = PatternFill(start_color=self.colors['header'], end_color=self.colors['header'], fill_type='solid')
            cell.alignment = Alignment(horizontal='center', vertical='center')
            
            # Add comment/note to header
            if header in header_comments:
                cell.comment = Comment(header_comments[header], "Metadata Generator")
                cell.comment.width = 300
                cell.comment.height = 100
        
        # Write data (BusinessKey will be set via formula after table creation)
        for row_idx, rule in enumerate(rules, start=2):
            # SourceIngestBusinessKey will be selected from dropdown
            ws.cell(row=row_idx, column=2, value=rule.TargetSchema)
            ws.cell(row=row_idx, column=3, value=rule.TargetTable)
            ws.cell(row=row_idx, column=4, value=rule.TransformationType)
            ws.cell(row=row_idx, column=5, value=rule.SourceColumn)
            ws.cell(row=row_idx, column=6, value=rule.TargetColumn)
            ws.cell(row=row_idx, column=7, value=rule.TransformationExpression)
            ws.cell(row=row_idx, column=8, value=rule.ExecutionOrder)
            ws.cell(row=row_idx, column=9, value=rule.IsActive)
            ws.cell(row=row_idx, column=10, value=rule.Notes)
            # BusinessKey will be set via formula after table creation
        
        # Create table
        table = Table(displayName="tblTransformationRules", ref=f"A1:{get_column_letter(len(headers))}{len(rules)+1}")
        style = TableStyleInfo(name="TableStyleMedium9", showFirstColumn=False,
                               showLastColumn=False, showRowStripes=True, showColumnStripes=False)
        table.tableStyleInfo = style
        ws.add_table(table)
        
        # Set BusinessKey formula using business key columns
        business_key_col = len(headers)
        business_key_formula = self._build_business_key_formula('Standardise Columns', business_key_cols)
        for row_idx in range(2, len(rules) + 2):
            ws.cell(row=row_idx, column=business_key_col, value=business_key_formula)
        
        # Data validation using named ranges
        if self.enable_validation:
            min_col, min_row, max_col, max_row = range_boundaries(table.ref)
            data_start_row = min_row + 1
            data_end_row = max_row
            safe_extension_end = max(data_end_row + 10000, data_end_row + 1)
            
            def get_col_for_header(header_name):
                try:
                    idx = headers.index(header_name)
                    return get_column_letter(min_col + idx)
                except ValueError:
                    return None
            
            # SourceIngestBusinessKey - dropdown from Ingest using table column reference
            source_ingest_col = get_col_for_header("SourceIngestBusinessKey")
            if source_ingest_col:
                dv_ingest = DataValidation(
                    type="list",
                    formula1="=IngestBusinessKeys",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Ingest Business Key",
                    error="SourceIngestBusinessKey must exist in Ingest sheet.",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_ingest)
                dv_ingest.add(f"{source_ingest_col}{data_start_row}:{source_ingest_col}{data_end_row}")
                dv_ingest.add(f"{source_ingest_col}{data_end_row+1}:{source_ingest_col}{safe_extension_end}")
            
            # TransformationType - enum validation using table column reference
            trans_type_col = get_col_for_header("TransformationType")
            if trans_type_col:
                dv_transtype = DataValidation(
                    type="list",
                    formula1="=TransformationType",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Transformation Type",
                    error="TransformationType must be one of the valid enum values (Rename, Cast, Filter, Aggregate, Join, Custom).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_transtype)
                dv_transtype.add(f"{trans_type_col}{data_start_row}:{trans_type_col}{data_end_row}")
                dv_transtype.add(f"{trans_type_col}{data_end_row+1}:{trans_type_col}{safe_extension_end}")
            
            # IsActive - enum validation using table column reference
            is_active_col = get_col_for_header("IsActive")
            if is_active_col:
                dv_yesno = DataValidation(
                    type="list",
                    formula1="=YesNo",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Yes/No Value",
                    error="Value must be either 'Yes' or 'No'.",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_yesno)
                dv_yesno.add(f"{is_active_col}{data_start_row}:{is_active_col}{data_end_row}")
                dv_yesno.add(f"{is_active_col}{data_end_row+1}:{is_active_col}{safe_extension_end}")
            
            # ExecutionOrder - whole number validation
            exec_order_col = get_col_for_header("ExecutionOrder")
            if exec_order_col:
                dv_execorder = DataValidation(
                    type="whole",
                    operator="greaterThanOrEqual",
                    formula1=1,
                    allow_blank=False,
                    errorTitle="Invalid Execution Order",
                    error="ExecutionOrder must be a whole number >= 1.",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_execorder)
                dv_execorder.add(f"{exec_order_col}{data_start_row}:{exec_order_col}{data_end_row}")
                dv_execorder.add(f"{exec_order_col}{data_end_row+1}:{exec_order_col}{safe_extension_end}")
        
        # Adjust column widths
        for col in range(1, len(headers) + 1):
            ws.column_dimensions[get_column_letter(col)].width = 20
    
    def create_validation_rules_sheet(self, rules: List[ValidationRule], ingest_controls: List[dict]):
        """Create Validation Rules sheet (Layer 6) - no GUIDs"""
        ws = self.wb.create_sheet("Validation Rules", 3)  # Fourth sheet
        
        # BusinessKey is last to ensure all columns exist before formula calculation
        business_key_cols = self.business_key_columns['Validation Rules']
        headers = [
            "IngestBusinessKey", "ValidationCategory",
            "ValidationScope", "ValidationCriteria", "SourceValue", "Notes", "BusinessKey"
        ]
        
        # Column header descriptions/comments (based on ValidationRule model)
        header_comments = {
            "IngestBusinessKey": "Business key of the Ingest record this validation applies to (from Ingest sheet). Select from dropdown.",
            "ValidationCategory": "Category of validation (Completeness, Reasonableness). Required field.",
            "ValidationScope": "Scope of validation (Row, Column, Table). Required field.",
            "ValidationCriteria": "Criteria for validation (RecordCount, ColumnCount, DataType, Aggregation, GroupBy, Checksum). Required field.",
            "SourceValue": "Expected value or threshold for the validation. Optional configuration value.",
            "Notes": "Additional notes or documentation for this validation rule.",
            "BusinessKey": "Unique business key for this validation rule (auto-calculated)."
        }
        
        # Write headers with comments
        for col, header in enumerate(headers, start=1):
            cell = ws.cell(row=1, column=col, value=header)
            cell.font = Font(bold=True, color='FFFFFF')
            cell.fill = PatternFill(start_color=self.colors['header'], end_color=self.colors['header'], fill_type='solid')
            cell.alignment = Alignment(horizontal='center', vertical='center')
            
            # Add comment/note to header
            if header in header_comments:
                cell.comment = Comment(header_comments[header], "Metadata Generator")
                cell.comment.width = 300
                cell.comment.height = 100
        
        # Write data (BusinessKey will be set via formula after table creation)
        for row_idx, rule in enumerate(rules, start=2):
            # IngestBusinessKey will be selected from dropdown
            ws.cell(row=row_idx, column=2, value=rule.ValidationCategory)
            ws.cell(row=row_idx, column=3, value=rule.ValidationScope)
            ws.cell(row=row_idx, column=4, value=rule.ValidationCriteria)
            ws.cell(row=row_idx, column=5, value=rule.SourceValue)
            ws.cell(row=row_idx, column=6, value=rule.Notes)
            # BusinessKey will be set via formula after table creation
        
        # Create table
        table = Table(displayName="tblValidationRules", ref=f"A1:{get_column_letter(len(headers))}{len(rules)+1}")
        style = TableStyleInfo(name="TableStyleMedium9", showFirstColumn=False,
                               showLastColumn=False, showRowStripes=True, showColumnStripes=False)
        table.tableStyleInfo = style
        ws.add_table(table)
        
        # Set BusinessKey formula using business key columns
        business_key_col = len(headers)
        business_key_formula = self._build_business_key_formula('Validation Rules', business_key_cols)
        for row_idx in range(2, len(rules) + 2):
            ws.cell(row=row_idx, column=business_key_col, value=business_key_formula)
        
        # Data validation using named ranges
        if self.enable_validation:
            min_col, min_row, max_col, max_row = range_boundaries(table.ref)
            data_start_row = min_row + 1
            data_end_row = max_row
            safe_extension_end = max(data_end_row + 10000, data_end_row + 1)
            
            def get_col_for_header(header_name):
                try:
                    idx = headers.index(header_name)
                    return get_column_letter(min_col + idx)
                except ValueError:
                    return None
            
            # IngestBusinessKey - dropdown from Ingest using table column reference
            ingest_bk_col = get_col_for_header("IngestBusinessKey")
            if ingest_bk_col:
                dv_ingest = DataValidation(
                    type="list",
                    formula1="=IngestBusinessKeys",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Ingest Business Key",
                    error="IngestBusinessKey must exist in Ingest sheet.",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_ingest)
                dv_ingest.add(f"{ingest_bk_col}{data_start_row}:{ingest_bk_col}{data_end_row}")
                dv_ingest.add(f"{ingest_bk_col}{data_end_row+1}:{ingest_bk_col}{safe_extension_end}")
            
            # ValidationCategory - enum validation using table column reference
            category_col = get_col_for_header("ValidationCategory")
            if category_col:
                dv_category = DataValidation(
                    type="list",
                    formula1="=ValidationCategory",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Validation Category",
                    error="ValidationCategory must be one of the valid enum values (Completeness, Reasonableness).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_category)
                dv_category.add(f"{category_col}{data_start_row}:{category_col}{data_end_row}")
                dv_category.add(f"{category_col}{data_end_row+1}:{category_col}{safe_extension_end}")
            
            # ValidationScope - enum validation using table column reference
            scope_col = get_col_for_header("ValidationScope")
            if scope_col:
                dv_scope = DataValidation(
                    type="list",
                    formula1="=RuleScope",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Rule Scope",
                    error="RuleScope must be one of the valid enum values (Row, Column, Table).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_scope)
                dv_scope.add(f"{scope_col}{data_start_row}:{scope_col}{data_end_row}")
                dv_scope.add(f"{scope_col}{data_end_row+1}:{scope_col}{safe_extension_end}")
            
            # ValidationCriteria - enum validation using table column reference
            criteria_col = get_col_for_header("ValidationCriteria")
            if criteria_col:
                dv_criteria = DataValidation(
                    type="list",
                    formula1="=ValidationCriteria",
                    allow_blank=False,
                    showDropDown=False,
                    errorTitle="Invalid Validation Criteria",
                    error="ValidationCriteria must be one of the valid enum values (RecordCount, ColumnCount, DataType, Aggregation, GroupBy, Checksum).",
                    showErrorMessage=True
                )
                ws.add_data_validation(dv_criteria)
                dv_criteria.add(f"{criteria_col}{data_start_row}:{criteria_col}{data_end_row}")
                dv_criteria.add(f"{criteria_col}{data_end_row+1}:{criteria_col}{safe_extension_end}")
        
        # Adjust column widths
        for col in range(1, len(headers) + 1):
            ws.column_dimensions[get_column_letter(col)].width = 20
    
    def generate_sample_data(self):
        """Generate sample data with denormalized ingest controls"""
        # Brazilian Ecommerce tables - denormalized with data source info
        br_ecom_tables = [
            ("olist_customers_dataset", "customer_id", "Customers data"),
            ("olist_orders_dataset", "order_id", "Orders data"),
            ("olist_order_items_dataset", "order_id,order_item_id", "Order items data"),
            ("olist_order_payments_dataset", "order_id,payment_sequential", "Order payments data"),
            ("olist_order_reviews_dataset", "review_id", "Order reviews data"),
            ("olist_products_dataset", "product_id", "Products data"),
            ("olist_sellers_dataset", "seller_id", "Sellers data"),
            ("product_category_name_translation", "product_category_name", "Product category translations")
        ]
        
        # Denormalized ingest controls (includes data source and connection info)
        ingest_controls = []
        for table, pk, desc in br_ecom_tables:
            ingest_controls.append({
                'SourceName': "Kaggle Brazilian Ecommerce",
                'SourceNamespace': "kaggle_br_ecom",
                'SourceType': SourceType.KAGGLE_API.value,
                'SourceURL': "https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce",
                'ConnectionName': "Kaggle API Connection",
                'ConnectionType': ConnectionType.KAGGLE_API.value,
                'SourceSchema': "public",  # Add SourceSchema
                'SourceTable': table,
                'FileType': FileType.Parquet.value,
                'LoadType': LoadType.Full.value,
                'PrimaryKeys': pk,
                'IsActive': YesNo.Yes.value,
                'ScheduleFrequency': ScheduleFrequency.Daily.value,
                'Notes': desc
            })
        
        # Sample data quality rules
        quality_rules = [
            DataQualityRule(
                IngestControlID=1,
                RuleName="Customer ID Not Null",
                RuleType=RuleType.Completeness,
                RuleScope=RuleScope.Column,
                ColumnName="customer_id",
                RuleDefinition="NOT NULL",
                Severity=Severity.Critical
            ),
            DataQualityRule(
                IngestControlID=2,
                RuleName="Order ID Not Null",
                RuleType=RuleType.Completeness,
                RuleScope=RuleScope.Column,
                ColumnName="order_id",
                RuleDefinition="NOT NULL",
                Severity=Severity.Critical
            )
        ]
        
        # Sample transformation rules
        transformation_rules = [
            TransformationRule(
                SourceIngestControlID=1,
                TargetSchema="silver",
                TargetTable="customers",
                TransformationType=TransformationType.Rename,
                SourceColumn="customer_id",
                TargetColumn="customer_id",
                TransformationExpression="customer_id",
                ExecutionOrder=1
            )
        ]
        
        # Sample validation rules
        validation_rules = [
            ValidationRule(
                IngestControlID=1,
                ValidationCategory=ValidationCategory.Completeness,
                ValidationScope=RuleScope.Row,
                ValidationCriteria=ValidationCriteria.RecordCount,
                SourceValue="100000"
            )
        ]
        
        return ingest_controls, quality_rules, transformation_rules, validation_rules
    
    def create_dashboard_sheet(self, ingest_controls: List[dict], quality_rules: List, transformation_rules: List, validation_rules: List):
        """Create Dashboard sheet with statistics and instructions"""
        ws = self.wb.create_sheet("Dashboard", 0)  # First sheet
        
        # Title
        ws['A1'] = "Metadata Management Dashboard"
        ws['A1'].font = Font(size=18, bold=True, color='FFFFFF')
        ws['A1'].fill = PatternFill(start_color=self.colors['header'], end_color=self.colors['header'], fill_type='solid')
        ws.merge_cells('A1:D1')
        ws.row_dimensions[1].height = 30
        
        # Statistics Section
        row = 3
        ws[f'A{row}'] = "Statistics"
        ws[f'A{row}'].font = Font(size=14, bold=True)
        ws.row_dimensions[row].height = 25
        
        row += 1
        stats = [
            ("Total Data Sources", len(set(ic.get('SourceName', '') for ic in ingest_controls))),
            ("Total Ingest Controls", len(ingest_controls)),
            ("Active Ingest Controls", sum(1 for ic in ingest_controls if ic.get('IsActive') == 'Yes')),
            ("Data Quality Rules", len(quality_rules)),
            ("Standardise Columns", len(transformation_rules)),
            ("Validation Rules", len(validation_rules)),
        ]
        
        for label, value in stats:
            ws[f'A{row}'] = label
            ws[f'A{row}'].font = Font(bold=True)
            ws[f'B{row}'] = value
            ws[f'B{row}'].font = Font(size=12, bold=True, color='366092')
            row += 1
        
        # Instructions Section
        row += 2
        ws[f'A{row}'] = "How to Add a New Data Source"
        ws[f'A{row}'].font = Font(size=14, bold=True)
        ws.row_dimensions[row].height = 25
        
        instructions = [
            "Step 1: Add Data Source",
            "   • Go to the 'Sources' sheet",
            "   • Add a new row with the following information:",
            "     - SourceName: Unique name for your data source (e.g., 'Sales Database')",
            "     - SourceNamespace: Logical grouping/namespace (e.g., 'sales', 'marketing')",
            "     - SourceType: Type of source (SQL, ADLS, KAGGLE_API, etc.)",
            "     - SourceURL: Connection string or URL to the data source",
            "     - ConnectionName: Name of the connection (must match connection details)",
            "     - ConnectionType: Type of connection (SQL, ADLS, SHORTCUT, MIRRORING, etc.)",
            "",
            "Step 2: Add Ingest",
            "   • Go to the 'Ingest' sheet",
            "   • Add a new row with:",
            "     - SourceName: Select from dropdown (must match Sources sheet)",
            "     - SourceSchema: Database schema name",
            "     - SourceTable: Table name to ingest",
            "     - FileType: Select from dropdown (Parquet, CSV, JSON, etc.)",
            "     - LoadType: Full or Incremental",
            "     - PrimaryKeys: Comma-separated list (e.g., 'id' or 'order_id,item_id')",
            "     - IsActive: Yes or No",
            "     - ScheduleFrequency: Daily, Weekly, Monthly, etc.",
            "",
            "Step 3: (Optional) Add Data Quality Rules",
            "   • Go to 'Data Quality Rules' sheet",
            "   • Select IngestBusinessKey from dropdown",
            "   • Define rules for data quality checks",
            "",
            "Step 4: (Optional) Add Standardise Columns rules",
            "   • Go to 'Standardise Columns' sheet",
            "   • Define how data should be transformed",
            "",
            "Important Notes:",
            "   • The 'Valid entries' sheet is locked and should not be modified",
            "   • All dropdowns use data validation - invalid entries will be rejected",
            "   • SourceName must exist in Sources sheet before using in Ingest",
            "   • PrimaryKeys should be comma-separated for composite keys",
        ]
        
        row += 1
        for instruction in instructions:
            ws[f'A{row}'] = instruction
            if instruction.startswith("Step") or instruction.startswith("Important"):
                ws[f'A{row}'].font = Font(bold=True, size=11)
            elif instruction.startswith("   •"):
                ws[f'A{row}'].font = Font(size=10)
            else:
                ws[f'A{row}'].font = Font(size=10, italic=True)
            row += 1
        
        # Adjust column widths
        ws.column_dimensions['A'].width = 60
        ws.column_dimensions['B'].width = 20
        ws.column_dimensions['C'].width = 20
        ws.column_dimensions['D'].width = 20
    
    def generate_workbook(self, output_path: str):
        """Generate the complete Excel workbook"""
        # Generate sample data
        ingest_controls, quality_rules, transformation_rules, validation_rules = self.generate_sample_data()
        
        # Create sheets in the correct order:
        # 1. Dashboard
        self.create_dashboard_sheet(ingest_controls, quality_rules, transformation_rules, validation_rules)
        
        # 2. Sources (Data Sources)
        self.create_data_sources_sheet(ingest_controls)
        
        # 3. Ingest (Ingest Control)
        self.create_ingest_control_sheet(ingest_controls)
        
        # 4. Validation Rules
        self.create_validation_rules_sheet(validation_rules, ingest_controls)
        
        # 5. Standardise Columns
        self.create_transformation_rules_sheet(transformation_rules, ingest_controls)
        
        # 6. Data Quality Rules
        self.create_data_quality_rules_sheet(quality_rules, ingest_controls)
        
        # 7. Valid entries (Enums) - last, needed by other sheets for data validation
        self.create_enums_sheet()
        
        # Save workbook
        self.wb.save(output_path)
        print(f"Excel workbook generated successfully: {output_path}")


if __name__ == "__main__":
    generator = MinimalExcelMetadataGenerator()
    generator.generate_workbook("metadata_template_minimal.xlsx")