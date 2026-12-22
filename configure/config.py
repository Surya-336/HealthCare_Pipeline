import os
from pathlib import Path
from pyspark.sql import DataFrame, SparkSession



project_root = Path(__file__).parent.parent


silver_csv_path = project_root / "data" / "silver" / "csv"
silver_parquet_path = project_root / "data" / "silver" / "parquet_files"

dim_gold_layer = project_root / "data" / "gold" /"dim_table"
facts_gold_layer = project_root / "data" / "gold" / "fact_table"


spark = (SparkSession.
         builder.
         appName('GoldLayer')
         .getOrCreate())
