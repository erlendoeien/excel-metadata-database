# Excel Metadata-Driven ELT Pipeline for Microsoft Fabric

A comprehensive, business-user-friendly Excel-based metadata structure for managing Microsoft Fabric ELT pipelines. This solution provides separate scripts for Excel setup, Fabric infrastructure setup, SQL database schema creation, and metadata syncing.

## Architecture

### Data Separation
- **Excel (Configuration/Immutable)**: Connections, data sources, ingest control config, quality rules, standardisation rules (column-level), validation rules
- **Fabric SQL Database (Runtime/Mutable)**: Watermarks, run statistics, logs, quality check results, validation results, execution status

### Script Organization

1. **excel_setup.py** - Generate Excel metadata workbook
2. **fabric_setup.sh** - Bash script for Fabric infrastructure setup (workspace, SQL DB, lakehouse, notebooks, semantic model)
3. **sql_schema.py** - SQLAlchemy models and schema creation for runtime data
4. **sync_metadata.py** - Open Mirroring sync (Fabric notebook compatible)
5. **setup_keyvault.py** - Store credentials in Azure Key Vault

## Installation

This project uses `uv` for dependency management and running scripts.

```bash
# Install uv if not already installed
curl -LsSf https://astral.sh/uv/install.sh | sh

# Install project dependencies
uv sync

# Note: Dependencies are managed via pyproject.toml. 
# requirements.txt is kept for reference only.
```

## Configuration

### 1. Authenticate with Azure CLI

This project uses Azure CLI default credentials for authentication. Make sure you're logged in:

```bash
az login
```

### 2. Create .env file

Copy `env.example` to `.env`:

```bash
cp env.example .env
```

### 3. Setup Fabric Infrastructure (Automatically Populates Configuration)

Run `fabric_setup.sh` to create the Fabric infrastructure. This script will automatically retrieve and save configuration values to your `.env` file:

```bash
./fabric_setup.sh --workspace-name "MyWorkspace"
```

The script will:
- Create a Fabric workspace
- Create a SQL Database for runtime metadata
- Create a Lakehouse for data storage
- **Automatically retrieve and save** workspace ID, lakehouse ID, and OneLake landing zone URL to `.env`
- Create notebooks (ingest, validate, transform, sync_metadata, serving_mlv) from `notebook-content.py` files
- Create a Direct Lake semantic model connected to the lakehouse

After running `fabric_setup.sh`, your `.env` file will be automatically updated with:
- `ONELAKE_WORKSPACE_ID` - Workspace ID
- `ONELAKE_MIRRORED_DB_ID` - Lakehouse/Mirrored Database ID
- `ONELAKE_LANDING_ZONE` - OneLake landing zone URL
- `FABRIC_WORKSPACE_NAME` - Workspace name
- `FABRIC_SQL_DB_NAME` - SQL Database name
- `FABRIC_LAKEHOUSE_NAME` - Lakehouse name
- `FABRIC_CAPACITY_ID` - Capacity ID

### 4. Configure SQL Connection String

You'll need to manually configure the SQL connection string. Get it from the Fabric portal under your SQL Database settings:

```bash
# Edit .env and add:
SQL_CONNECTION_STRING=mssql+pyodbc://<server>;database=<db>;UID=<user>;PWD=<password>;Driver={ODBC Driver 18 for SQL Server}
```

### 3. (Optional) Store credentials in Azure Key Vault

```bash
# Store all credentials from .env to Azure Key Vault
uv run setup_keyvault.py --key-vault-name your-key-vault-name

# Or use dry-run to see what would be stored
uv run setup_keyvault.py --key-vault-name your-key-vault-name --dry-run
```

## Usage

### 1. Generate Excel Metadata Workbook

```bash
# Using uv (recommended)
uv run excel_setup.py [output_path]

# Or using the script entry point
uv run excel-setup [output_path]
```

The output path can also be set via `EXCEL_METADATA_PATH` in `.env`.

### 2. Setup Fabric Infrastructure

```bash
# Run the bash script directly
./fabric_setup.sh --workspace-name "MyWorkspace"

# Or with explicit parameters
./fabric_setup.sh \
  --workspace-name "MyWorkspace" \
  --sql-db-name "MetadataDB" \
  --lakehouse-name "DataLakehouse" \
  --semantic-model-name "DataModel" \
  --capacity-id <capacity_id>

# Or using bash explicitly
bash fabric_setup.sh --workspace-name "MyWorkspace"
```

The script will:
- Create a Fabric workspace
- Create a SQL Database for runtime metadata
- Create a Lakehouse for data storage
- **Automatically retrieve and save** workspace ID, lakehouse ID, and OneLake landing zone URL to `.env`
- Create notebooks (ingest, validate, transform, sync_metadata, serving_mlv) from `notebook-content.py` files
- Create a Direct Lake semantic model connected to the lakehouse
- Optionally connect to a DevOps repository

**Important**: After running `fabric_setup.sh`, your `.env` file will be automatically updated with the retrieved configuration values. You only need to manually configure `SQL_CONNECTION_STRING` (see Configuration section above).

Capacity ID can be set via `FABRIC_CAPACITY_ID` in `.env`. If not provided, the script will interactively prompt you to select from available capacities.

### 3. Create SQL Database Schema

```bash
# Using uv with connection string from .env
uv run sql_schema.py

# Or provide connection string directly
uv run sql_schema.py "mssql+pyodbc://<connection_string>"
```

Connection string can be set via `SQL_CONNECTION_STRING` in `.env`.

### 4. Sync Excel Metadata to Delta Tables (Audit SQL Database)

#### In a Fabric Notebook (recommended):

Run the `sync_metadata.Notebook` notebook, which uses `Utils` to `%run` the libraries and syncs metadata.

Or run it manually:

First, load the Utils notebook:

```python
# Load libraries (each notebook is %run separately)
%run Utils

# Uses Azure CLI default credentials (az login)
# Configuration loaded from .env automatically
sync_excel_metadata(
    excel_path="/lakehouse/default/Files/metadata_template.xlsx",
    temp_location="/lakehouse/default/Files/temp/",
    landing_zone="https://onelake.dfs.fabric.microsoft.com/<workspace_id>/<mirrored_db_id>/Files/LandingZone",
    schema_name="metadata",
    clean=True
)
```

**Note**: The `setup/` folder contains source files for local CLI development. In Fabric notebooks, always use the Library notebooks from the `Library/` folder via the LibraryManager.

#### From Command Line:

```bash
# Using uv (configuration loaded from .env, uses Azure CLI auth)
uv run sync_metadata.py --clean

# Or override specific values
uv run sync_metadata.py \
  --excel-path metadata_template.xlsx \
  --landing-zone "https://onelake.dfs.fabric.microsoft.com/<workspace_id>/<mirrored_db_id>/Files/LandingZone" \
  --schema-name metadata \
  --clean
```

**Authentication**: Uses Azure CLI default credentials. Make sure you're logged in with `az login`.

All configuration values are loaded from `.env` file automatically (populated by `fabric_setup.sh`). Command-line arguments override environment variables.

## End-to-End Pipeline Flow

1. **Generate Excel metadata**: run `excel_setup.py` and fill in Connections, Data Sources, Ingest Control, Data Quality Rules, Standardise Columns.
2. **Create Fabric assets**: run `fabric_setup.sh` to create workspace, lakehouse, SQL database, notebooks, and semantic model.
3. **Create runtime SQL schema**: run `sql_schema.py` against the Audit SQL database (runtime tables).
4. **Sync Excel metadata to Audit SQL**: run `100_Raw/000_SyncMetadata_new.Notebook` (or `sync_excel_metadata` from `MetadataSync`).
5. **Ingest data**: run `100_Raw/ingest.Notebook` to land raw data into Delta based on metadata.
6. **Orchestrate raw loads**: run `100_Raw/110_Raw.Notebook` (calls `110_Raw_Template` per table).
7. **Data quality checks**: use `tblDataQualityRules` (rules are synced; execution notebooks can be extended to apply them).
8. **Standardise data + MLVs**: run `200_Standard/120_Standardise.Notebook` (calls `120_Standardise_Template` per table and creates or replaces standard MLVs).
9. **Build dims/facts**: refine or generate notebooks from standardised data and MLVs as needed.

## Testing

After setting up your `.env` file, test all scripts:

```bash
# Run test script using uv
uv run test_scripts.py

# Or using the script entry point
uv run test-scripts
```

This will verify:
- Excel generation works
- SQL schema creation (if connection string provided)
- Metadata sync function loads (requires credentials)
- Fabric setup function loads
- Library imports work (ingest, validate, transform)

See [TESTING.md](TESTING.md) for detailed testing instructions.

## Data Models

### Configuration Models (Excel)
- `Connection` - Source system connections
- `DataSource` - Data source definitions
- `IngestControl` - Ingestion configuration (no runtime fields)
- `DataQualityRule` - Data quality rules
- `TransformationRule` - Standardisation rules (column-level)
- `ValidationRule` - Validation rules (no runtime fields)

### Runtime Models (SQL Database)
- `Watermark` - Incremental load tracking
- `RunStat` - Execution statistics
- `RunLog` - Execution logs
- `DataQualityCheckResult` - Quality check results
- `ValidationResult` - Validation check results
- `IngestControlRuntime` - Runtime state

## Excel Structure

### Sheets (in order)
1. **Welcome & Guide** - Instructions and navigation
2. **Overview & Statistics** - Auto-calculated metrics
3. **Connections** - Source system connections
4. **Data Sources** - Data source definitions
5. **Ingest Control** - Ingestion configuration
6. **Data Quality Rules** - Quality check definitions
7. **Standardise Columns** - Column-level standardisation rules
8. **Validation Rules** - Validation check definitions
9. **Enums** - Allowed values for data validation

### Key Features
- **Automatic Formulas**: Composite keys, GUIDs, lookups
- **Data Validation**: Dropdown lists referencing Enums sheet
- **Color Coding**: Status indicators and visual feedback
- **Sample Data**: Two Kaggle datasets pre-configured

## Validation

The sync process validates data using:
1. **Pydantic Models**: Type safety and field validation
2. **Enum Validation**: Values must match Excel Enums sheet
3. **Referential Integrity**: Foreign key relationships checked

## Using Libraries in Fabric Notebooks

All libraries are organized in the `Library/` folder as Fabric notebooks and loaded via `Utils`. The `setup/` folder contains source Python files for local CLI development only - **do not import from `setup/` in Fabric notebooks**.

### Utils Integration

Run `Utils.Notebook` in your workspace to `%run` each library notebook into the current session.

```python
# Load all libraries at once
%run Utils

# Call functions/classes directly (they are in the notebook namespace):
# ingest_data(...), process_transformations(...), sync_excel_metadata(...), etc.
```

#### Available Libraries

- **Ingest** - Data ingestion functions
- **Transform** - Data standardisation/transformation functions
- **Validate** - Data validation functions
- **Models** - Pydantic models for configuration (Connection, DataSource, IngestControl, etc.)
- **OpenMirroring** - OpenMirroringClient for syncing data to Delta tables
- **SQLSchema** - SQLAlchemy models and schema utilities
- **MetadataSync** - MetadataSyncer class and sync functions

Libraries are designed to run directly in notebook context.

### Notebook Serialization

Notebooks are serialized as `notebook-content.py` files per [Microsoft Learn documentation](https://learn.microsoft.com/en-us/fabric/data-engineering/notebook-source-control-deployment):
- Markdown cells: `# MAGIC %md\n# MAGIC ...`
- Code cells: Pure Python code
- Cell separators: `# COMMAND ----------`

## Project Structure

```
excel-metadata-demo/
├── env.example                  # Example environment variables
├── .env                         # Local credentials (gitignored)
├── pyproject.toml               # UV project configuration
├── uv.lock                      # UV lock file (auto-generated)
│
├── setup/                       # Source files for local CLI development
│   ├── excel_generator.py       # Excel generation logic
│   ├── excel_setup.py           # Excel workbook generation
│   ├── models.py                # Pydantic models (source)
│   ├── runtime_models.py        # Runtime Pydantic models (source)
│   ├── openmirroring_client.py  # Open Mirroring client (source)
│   ├── sql_schema.py            # SQLAlchemy models (source)
│   ├── sync_metadata.py         # Metadata sync (source)
│   ├── setup_keyvault.py        # Azure Key Vault setup
│   └── test_scripts.py          # Test all scripts
│
├── fabric_setup.sh              # Bash script for Fabric infrastructure setup
│
├── 000_Library/                 # Fabric notebook libraries (use in notebooks)
│   ├── ingest.Notebook/
│   ├── transform.Notebook/
│   ├── validate.Notebook/
│   ├── models.Notebook/
│   ├── openmirroring.Notebook/
│   └── metadatasync.Notebook/
│
├── Utils.Notebook/              # Loads library notebooks via %run
│
├── 100_Raw/                     # Raw layer notebooks
│   ├── ingest.Notebook/         # Ingest data into landing zone
│   ├── 110_Raw.Notebook/         # Orchestrates per-table raw loads
│   ├── 110_Raw_Template.Notebook/ # Per-table raw template
│   └── 000_SyncMetadata_new.Notebook/ # Metadata sync execution
│
├── 200_Standard/                # Standard layer notebooks
│   ├── 120_Standardise.Notebook/         # Orchestrates per-table standardisation
│   └── 120_Standardise_Template.Notebook/ # Per-table standardise + MLV
│
├── 300_Transform/               # Transform layer notebooks
│   └── serving_mlv.Notebook/    # MLV generation utilities
│
└── [Other Fabric artifacts: Lakehouse, SQL Database, Semantic Model, etc.]
```

**Important**: 
- **`setup/` folder**: Source Python files for local CLI development. Use these for command-line scripts.
- **`000_Library/` folder**: Fabric notebook libraries. Use these in Fabric notebooks via `%run Utils`.
- **Execution notebooks** (`100_Raw/*`, `200_Standard/*`, `300_Transform/*`): Notebooks that execute the pipeline steps.

## Key Differences from Original

### Removed from Excel
- `LastRunDate`, `LastRunStatus` from IngestControl
- `LastRunDate`, `Status`, `TargetValue` from ValidationRule

### Added to SQL Database
- `IngestControlRuntime` table for runtime state
- `RunStats` table for execution statistics
- `RunLogs` table for detailed logs
- `Watermarks` table for incremental loads
- `DataQualityCheckResults` table for quality results
- `ValidationResults` table for validation results

## Best Practices

1. **Always backup** the Excel file before making changes
2. **Use dropdown lists** for enum fields to maintain data integrity
3. **Don't edit** auto-generated fields (GUIDs, Composite Keys)
4. **Validate** before syncing using Pydantic models
5. **Version control** the Excel file or export to JSON/YAML
6. **Separate concerns**: Configuration in Excel, runtime data in SQL
7. **Store credentials securely**: Use Azure Key Vault for production

## Troubleshooting

### Excel Generation Issues
- Ensure `openpyxl` is installed: `uv sync`
- Check file permissions for output path

### Fabric Setup Issues
- Ensure `fabric-cli` is installed: `uv sync`
- Authenticate with `fab auth login`
- Authenticate with Azure CLI: `az login`
- Verify capacity access

### Sync Issues
- Verify you're authenticated with Azure CLI: `az login`
- Verify your Azure account has proper permissions on OneLake
- Check landing zone URL format (should be automatically set by `fabric_setup.sh`)
- Ensure temp location exists and is writable
- Review validation errors in console output

### Validation Errors
- Check Pydantic model validation errors in console
- Ensure required fields are populated
- Verify enum values match allowed values from Excel Enums sheet

### Key Vault Setup Issues
- Ensure you're authenticated with Azure CLI: `az login`
- Verify Key Vault exists and you have permissions
- Check that Key Vault name is correct

## References

- [Microsoft Fabric Metadata-Driven Lakehouse Playbook](https://blog.fabric.microsoft.com/en/blog/playbook-for-metadata-driven-lakehouse-implementation-in-microsoft-fabric/)
- [FMD Framework Data Model](https://github.com/edkreuk/FMD_FRAMEWORK/wiki/Data-Model)
- [Fabric CLI Documentation](https://microsoft.github.io/fabric-cli/)
- [Open Mirroring Python SDK](https://github.com/microsoft/fabric-toolbox/tree/main/tools/OpenMirroringPythonSDK)
- [Using Custom Libraries in Fabric](https://blog.gbrueckl.at/2025/06/using-custom-libraries-in-microsoft-fabric-data-engineering/)
- [Notebook Source Control and Deployment](https://learn.microsoft.com/en-us/fabric/data-engineering/notebook-source-control-deployment)

## License

This project follows the same license as the Microsoft Fabric Toolbox examples (MIT License).
