# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "4d14d4cf-8e6e-4d7f-bdf6-ffbbc295e41e",
# META       "default_lakehouse_name": "OlistInsights",
# META       "default_lakehouse_workspace_id": "81e0a789-df05-42d5-b44b-3d2bbeae07ff",
# META       "known_lakehouses": [
# META         {
# META           "id": "4d14d4cf-8e6e-4d7f-bdf6-ffbbc295e41e"
# META         }
# META       ]
# META     },
# META     "mirrored_db": {}
# META   }
# META }

# MARKDOWN ********************

# # Sync Excel Metadata to Audit SQL Database
# This notebook syncs the Excel metadata workbook into the Audit SQL database
# via Open Mirroring (LandingZone). It uses the MetadataSync library loaded
# by Utils.

# CELL ********************

try:
    import pydantic
except (ImportError, ModuleNotFoundError):
    print("Package is not installed - installing")
    get_ipython().run_line_magic('pip', 'install pydantic -q --force')
    notebookutils.session.restartPython()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pydantic

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run Utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Defaults (override via environment variables)
excel_path = "/lakehouse/default/Files/Landing/ExcelDemo/metadata_template.xlsx"
temp_location = "/lakehouse/default/Files/temp/"
schema_name = "metadata"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from sempy import fabric

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mirrored_databases_df = fabric.list_items(type="MirroredDatabase")
mirrored_metadata_df = mirrored_databases_df[mirrored_databases_df["Display Name"] == "Metadata"]
mirr_id, ws_id = mirrored_metadata_df.loc[0, ["Id", "Workspace Id"]].tolist()
landing_zone = f"https://onelake.dfs.fabric.microsoft.com/{ws_id}/{mirr_id}/Files/LandingZone/"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if not landing_zone:
    raise ValueError(
        "ONELAKE_LANDING_ZONE is not set. Point it to the Metadata mirrored database LandingZone."
    )

# Initialize client (uses DefaultAzureCredential - Azure CLI authentication)
client = OpenMirroringClient(host=landing_zone)

# Initialize syncer
syncer = MetadataSyncer(client, schema_name=schema_name)

# Sync metadata
syncer.sync_metadata_tables(excel_path, temp_location, clean=True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
