
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col

from configure.config import  dim_gold_layer, facts_gold_layer

# --------------------------------------------------
# 1. PROJECT PATHS
# --------------------------------------------------


DIMENSION_PATH = dim_gold_layer
FACT_PATH = facts_gold_layer

# --------------------------------------------------
# 2. LOAD GOLD TABLES
# --------------------------------------------------

def load_gold_tables(spark: SparkSession):

    dimensions = {
        "dim_patients": spark.read.csv(
            str(DIMENSION_PATH / "dim_patients.csv"),header=True,inferSchema=True
        ),

        "dim_hospital": spark.read.csv(
            str(DIMENSION_PATH / "dim_hospital.csv")
        ),

        "dim_providers": spark.read.csv(
            str(DIMENSION_PATH / "dim_providers.csv")
        ),

        "dim_date": spark.read.csv(
            str(DIMENSION_PATH / "dim_date.csv")
        )
    }
    
    dimensions["dim_patients"].show(5)

    facts = {
        "fact_encounters": spark.read.csv(
            str(FACT_PATH / "fact_encounters.csv")
        ),

        "fact_observations": spark.read.csv(
            str(FACT_PATH / "fact_observations.csv")
        ),

        "fact_medications": spark.read.csv(
            str(FACT_PATH / "fact_medications.csv")
        ),

        "fact_conditions": spark.read.csv(
            str(FACT_PATH / "fact_conditions.csv")
        )
    }

    return dimensions, facts


# --------------------------------------------------
# 3. VALIDATE DIMENSION TABLES
# --------------------------------------------------

def validate_dimension(
    df: DataFrame,
    table_name: str,
    surrogate_key: str,
    natural_key: str = None
):
    print(f"Validating dimension table: {table_name}")

    total_records = df.count()
    print(f"Total Records : {total_records}")

 # Check whether required columns exist

    required_columns = [surrogate_key]

    if natural_key:
        required_columns.append(natural_key)

    missing_columns = [
        c for c in required_columns
        if c not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"{table_name}: Missing columns {missing_columns}"
        )
    print(f"{table_name}: Required columns exist: {required_columns}")

    #check for nulls in surrogate key

    null_condition = col(surrogate_key).isNull()

    if natural_key:
        null_condition = (
            null_condition | col(natural_key).isNull()
        )
        print(null_condition)

    null_count = df.filter(null_condition).count()

    print("Null key records:", null_count)

    #check for duplicate surrogate keys

    duplicate_surogate = (df.groupBy(surrogate_key)
                        .count()
                        .filter(col('count')>1)
                        )

    print(f"Duplicate Surrogate Keys :  {duplicate_surogate}")

    #check for duplicate natural key

    duplicate_natural = 0

    if natural_key:

        duplicate_natural = (df.groupBy(natural_key)
                             .count()
                            .filter(col('count')>1))
        print(f"Duplicate Natural Keys: {duplicate_natural}")

    #Final Result

    if (null_count == 0 and duplicate_surogate == 0 and duplicate_natural == 0):
        print(f"Success :{table_name}")

    else:
        raise ValueError(
            f"Dimension Validation Failed : {table_name}"
        )
# --------------------------------------------------
# 4. VALIDATE FACT TABLE GRAIN
# --------------------------------------------------

def validate_fact(
    df: DataFrame,
    table_name: str,
    grain_column: str
):

    print(f"Validating fact : {table_name}")

    total_records = df.count()
    print(f"Total Records : {total_records}")

    #check for nulls

    null_count = df.filter(
        col(grain_column).isNull()
        ).count()

    print(f"Null Records : {null_count}")

    #check for duplicate record
    
    duplicate_count = (df.groupBy(col(grain_column))
                  .count()
                  .filter(col('count')>1) )
    print(f"Duplicate Records :  {duplicate_count}")

    if null_count == 0 and duplicate_count == 0:
        print(f"SUCCESS: {table_name}")

    else:
       raise ValueError(
            f"Fact validation failed: {table_name}"
        )
    
# --------------------------------------------------
# 5. VALIDATE FOREIGN KEYS
# --------------------------------------------------

def validate_foreign_key(
    fact_df: DataFrame,
    dim_df: DataFrame,
    fact_key: str,
    dim_key: str,
    fact_name: str,
    dim_name: str
):
    pass

# --------------------------------------------------
# 6. GOLD LAYER VALIDATION
# --------------------------------------------------

def validate_gold_layer(spark: SparkSession):

    dimensions, facts = load_gold_tables(spark)

    errors = []
    pass

    # ----------------------------------------------
    # A. DIMENSION VALIDATION
    # ----------------------------------------------

  

    # ----------------------------------------------
    # B. FACT TABLE VALIDATION
    # ----------------------------------------------


    # ----------------------------------------------
    # C. FOREIGN KEY VALIDATION
    # ----------------------------------------------

  

    # ----------------------------------------------
    # D. FINAL VALIDATION REPORT
    # ----------------------------------------------


if __name__ == "__main__":
    spark = SparkSession.builder.appName("GoldLayerValidation").getOrCreate()
    validate_dimension(
        df=load_gold_tables(spark)[0]["dim_patients"],
        table_name="dim_patients",
        surrogate_key="patient_key"
    )
