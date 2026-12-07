import os
from pathlib import Path

project_root = Path(__file__).parent.parent
silver_csv_path = project_root / "data" / "silver" / "csv"
silver_parquet_path = project_root / "data" / "silver" / "parquet_files"

dim_gold_layer = project_root / "data" / "gold" /"dim_table"
fact_gold_layer = project_root / "data" / "gold" / "fact_table"
