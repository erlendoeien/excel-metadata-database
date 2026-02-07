#!/bin/bash
# fabric_setup.sh - Simple Fabric infrastructure setup using fabric-cli


# Default values
WORKSPACE_NAME="ExcelMetadataDemo"
SQL_DB_NAME="Audit"
LAKEHOUSE_NAME="OlistInsights"
SEMANTIC_MODEL_NAME="Sales"
CAPACITY_ID=""
DEVOPS_REPO=""
DEVOPS_BRANCH="main"

# Note: We don't check workspace name for placeholders as "MyWorkspace" is a valid name
# The user will be prompted if it's empty anyway

# Parse command-line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --workspace-name)
            WORKSPACE_NAME="$2"
            shift 2
            ;;
        --sql-db-name)
            SQL_DB_NAME="$2"
            shift 2
            ;;
        --lakehouse-name)
            LAKEHOUSE_NAME="$2"
            shift 2
            ;;
        --semantic-model-name)
            SEMANTIC_MODEL_NAME="$2"
            shift 2
            ;;
        --capacity-name)
            CAPACITY_NAME="$2"
            shift 2
            ;;
        --devops-repo)
            DEVOPS_REPO="$2"
            shift 2
            ;;
        --devops-branch)
            DEVOPS_BRANCH="$2"
            shift 2
            ;;
        *)
            echo "Unknown option: $1"
            echo "Usage: $0 [--workspace-name NAME] [--sql-db-name NAME] [--lakehouse-name NAME] [--semantic-model-name NAME] [--capacity-name NAME] [--devops-repo URL] [--devops-branch BRANCH]"
            exit 1
            ;;
    esac
done


# Function to select capacity interactively
select_capacity() {
    echo "Fetching available capacities..." >&2
    capacities_output=$(fab ls .capacities 2>&1)
    
    # Check if we got output
    if [ -z "$capacities_output" ]; then
        echo "No output from 'fab ls .capacities'" >&2
        echo -n "Enter capacity name manually: " >&2
        read choice < /dev/tty
        echo "$choice"
        return
    fi
    
    # Parse as list (like ls output) - extract capacity names
    echo "" >&2
    echo "Available capacities:" >&2
    
    # Try to extract capacity names from the list output
    # Format might be: name.Capacity or just names in a list
    capacity_names=$(echo "$capacities_output" | grep -oE '[A-Za-z0-9_-]+\.Capacity' | sed 's/\.Capacity$//' 2>/dev/null)
    
    if [ -z "$capacity_names" ]; then
        # If no .Capacity pattern found, try to get non-empty lines
        capacity_names=$(echo "$capacities_output" | grep -vE '^[[:space:]]*$' | grep -vE '^[[:space:]]*#' | head -20)
    fi
    
    if [ -z "$capacity_names" ]; then
        # If still empty, show raw output
        echo "$capacities_output" >&2
        echo "" >&2
        echo -n "Enter capacity name from above: " >&2
        read choice < /dev/tty
        echo "$choice"
        return
    fi
    
    # Display numbered list
    echo "$capacity_names" | nl -w2 -s'. ' >&2
    echo "" >&2
    echo -n "Select capacity (number or enter name): " >&2
    read choice < /dev/tty
    
    # If it's a number, get the corresponding name
    if [[ "$choice" =~ ^[0-9]+$ ]]; then
        selected=$(echo "$capacity_names" | sed -n "${choice}p")
        if [ -n "$selected" ]; then
            echo "$selected"
            return
        fi
    fi
    
    # Return the user's choice (name)
    echo "$choice"
}

# Interactive prompts for required values
echo "============================================================"
echo "Fabric Infrastructure Setup - Configuration"
echo "============================================================"

# Step 1: Select capacity first
echo ""
if [ -z "$CAPACITY_NAME" ]; then
    echo "Capacity selection required"
    CAPACITY_NAME=$(select_capacity)
    echo ""
else
    echo "Using capacity: $CAPACITY_NAME"
    echo ""
fi

# Step 2: Prompt for workspace name (with default in parentheses)
echo ""
if [ -z "$WORKSPACE_NAME" ]; then
    echo -n "Enter workspace name (default: MyWorkspace): "
    read WORKSPACE_NAME
    [ -z "$WORKSPACE_NAME" ] && WORKSPACE_NAME="MyWorkspace"
fi

echo ""
echo "============================================================"
echo "Fabric Infrastructure Setup"
echo "============================================================"

# Create workspace
echo "Creating workspace: $WORKSPACE_NAME"
exists_output=$(fab exists "${WORKSPACE_NAME}.Workspace" 2>&1)
if echo "$exists_output" | grep -qE '(true|True|TRUE)'; then
    echo "Workspace already exists, skipping creation"
else
    fab create "${WORKSPACE_NAME}.Workspace" -P "capacityname=${CAPACITY_NAME}"
    echo "✓ Workspace created: $WORKSPACE_NAME"
fi

# Get workspace ID
WORKSPACE_ID=$(fab get "${WORKSPACE_NAME}.Workspace" -q id)

# Connect DevOps repo if provided
[ -n "$DEVOPS_REPO" ] && fab set git --repo "$DEVOPS_REPO" --branch "$DEVOPS_BRANCH"

# Navigate to workspace
fab cd "${WORKSPACE_NAME}.Workspace"

# Create SQL Database
echo "Creating SQL Database: $SQL_DB_NAME"
exists_output=$(fab exists "${WORKSPACE_NAME}.Workspace/${SQL_DB_NAME}.SQLDatabase" 2>&1)
if echo "$exists_output" | grep -qE '(true|True|TRUE)'; then
    echo "SQL Database already exists, skipping creation"
else
    fab create "${WORKSPACE_NAME}.Workspace/${SQL_DB_NAME}.SQLDatabase"
    echo "✓ SQL Database created: $SQL_DB_NAME"
fi

# Get SQL Database ID
SQL_DB_ID=$(fab get "${WORKSPACE_NAME}.Workspace/${SQL_DB_NAME}.SQLDatabase" -q id)

# Create Lakehouse
echo "Creating Lakehouse: $LAKEHOUSE_NAME"
exists_output=$(fab exists "${WORKSPACE_NAME}.Workspace/${LAKEHOUSE_NAME}.Lakehouse" 2>&1)
if echo "$exists_output" | grep -qE '(true|True|TRUE)'; then
    echo "Lakehouse already exists, skipping creation"
else
    fab create "${WORKSPACE_NAME}.Workspace/${LAKEHOUSE_NAME}.Lakehouse"
    echo "✓ Lakehouse created: $LAKEHOUSE_NAME"
fi

# Get Lakehouse ID (this is the mirrored database ID for OneLake)
LAKEHOUSE_ID=$(fab get "${WORKSPACE_NAME}.Workspace/${LAKEHOUSE_NAME}.Lakehouse" -q id)
MIRRORED_DB_ID="$LAKEHOUSE_ID"

# Create notebooks from notebook-content.py files
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
notebooks=("ingest" "validate" "transform")

for notebook_name in "${notebooks[@]}"; do
    notebook_file="${SCRIPT_DIR}/${notebook_name}/notebook-content.py"
    echo "Creating notebook: $notebook_name"
    exists_output=$(fab exists "${WORKSPACE_NAME}.Workspace/${notebook_name}.Notebook" 2>&1)
    if echo "$exists_output" | grep -qE '(true|True|TRUE)'; then
        echo "Notebook already exists, skipping creation"
    else
        fab create "${WORKSPACE_NAME}.Workspace/${notebook_name}.Notebook"
    fi
    [ -f "$notebook_file" ] && fab import "${WORKSPACE_NAME}.Workspace/${notebook_name}.Notebook" -i "$notebook_file" --format FabricGitSource -f
done

# Create semantic model (Direct Lake, connected to lakehouse)
echo "Creating semantic model: $SEMANTIC_MODEL_NAME"
exists_output=$(fab exists "${WORKSPACE_NAME}.Workspace/${SEMANTIC_MODEL_NAME}.SemanticModel" 2>&1)
if echo "$exists_output" | grep -qE '(true|True|TRUE)'; then
    echo "Semantic model already exists, skipping creation"
else
    fab create "${WORKSPACE_NAME}.Workspace/${SEMANTIC_MODEL_NAME}.SemanticModel" -P "lakehouse=${LAKEHOUSE_NAME}" || \
    python3 <<PYTHON_SCRIPT
from sempy_labs.directlake import create_direct_lake_semantic_model
create_direct_lake_semantic_model(
    workspace="${WORKSPACE_NAME}",
    semantic_model_name="${SEMANTIC_MODEL_NAME}",
    lakehouse_name="${LAKEHOUSE_NAME}"
)
PYTHON_SCRIPT
fi

echo "============================================================"
echo "Infrastructure setup completed!"
echo "============================================================"
echo "Workspace: $WORKSPACE_NAME"
echo "Workspace ID: $WORKSPACE_ID"
echo "SQL Database: $SQL_DB_NAME"
echo "SQL Database ID: $SQL_DB_ID"
echo "Lakehouse: $LAKEHOUSE_NAME"
echo "Lakehouse ID: $LAKEHOUSE_ID"
echo "Semantic Model: $SEMANTIC_MODEL_NAME"

