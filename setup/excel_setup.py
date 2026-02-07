"""
Standalone script to generate minimalistic Excel metadata workbook.
This script creates the Excel file with one sheet per layer, no GUIDs, but keeps concats.

Usage:
    uv run excel_setup.py [output_path] [--no-validation]
    or
    uv run excel-setup [output_path] [--no-validation]

Options:
    --no-validation    Skip data validation (dropdowns) - can help avoid corruption
"""

import os
import sys

from dotenv import load_dotenv

# Load environment variables
load_dotenv()

from excel_generator_minimal import MinimalExcelMetadataGenerator


def main():
    """Generate Excel metadata workbook"""
    # Parse arguments
    args = sys.argv[1:]
    output_path = None
    enable_validation = True
    
    for arg in args:
        if arg == "--no-validation":
            enable_validation = False
        elif not arg.startswith("--"):
            output_path = arg
    
    # Get output path from args or env
    if not output_path:
        output_path = os.getenv("EXCEL_METADATA_PATH", "metadata_template.xlsx")
    
    print(f"Generating minimalistic Excel metadata workbook: {output_path}")
    if not enable_validation:
        print("  Note: Data validation disabled (--no-validation)")
    
    generator = MinimalExcelMetadataGenerator(
        enable_validation=enable_validation
    )
    generator.generate_workbook(output_path)
    print(f"✓ Excel workbook generated successfully: {output_path}")


if __name__ == "__main__":
    main()
