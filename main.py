import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
# import pyspark.pandas as ps

# Tell PySpark to use the exact Python interpreter running this script.
# On Windows, Spark launches worker processes that may otherwise resolve
# `python` to the Microsoft Store alias instead of the active venv.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Initialize a local SparkSession
spark = (
    SparkSession.builder.appName("VSCodePySparkTest")
    .master("local[*]")
    .getOrCreate()
)

# Create a sample DataFrame
print("Creating the DataFrames")
data = [("Alice", 34), ("Bob", 45), ("Charlie", 29)]
columns = ["Name", "Age"]
df = spark.createDataFrame(data, columns)

# data2 = data = [("John", 33), ("TMP", 47), ("Carls", 19)]
# column2 = ["Name", "Age"]
# df2 = ps.DataFrame(data2,column2)

#Adding new column to the DataFrame
df = df.withColumn('new',lit("fun"))
print(df.head())
# Display the DataFrame and schema
df.show()
df.printSchema()

# print(f"this is df2 --> {df2.shape}")
print(f"output for the DataFrame is Below With rows :{df.count()} and columns:{len(df.columns)}")

# Stop the session
spark.stop()
