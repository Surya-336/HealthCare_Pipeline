from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = (SparkSession.builder.appName("CleanPyspark")
    .master("local[*]")
    .getOrCreate())

# / ---------------------------------------------------------------------------- /
# COMMON REUSABLE FUNCTIONS

def check_special_characters(df : DataFrame) -> DataFrame:
      for column, dtype in df.dtypes:
            if dtype == "string" or dtype == "int" or dtype == "double" or dtype == "float":
                  matching_rows = df.filter(
                                          col(column).rlike(r"[^a-zA-Z0-9 ]")
                                    )
                  print(f"{column}: {matching_rows.count()} rows contain special characters")
                  matching_rows.select(column).distinct().show(truncate=False)
      return df

def clean_columnnames(df:DataFrame) -> DataFrame:

      for old_column in df.columns:
            new_col = old_column.strip().lower().replace(" ","_")
            df = df.withColumnRenamed(old_column,new_col)
      return df


def trim_string_columns(df:DataFrame) -> DataFrame:

      for column,dtype in df.dtypes:
            if dtype == "string":
                  df = df.withColumn(column,trim(column))

      return df    


def check_nulls_in_column(df):

      null_count = df.select([count(
            when(col(c).isNull(),1)
            ).alias(c)
            for c in df.columns
      ])
      return null_count