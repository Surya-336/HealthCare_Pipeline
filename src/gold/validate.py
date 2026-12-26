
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
            str(DIMENSION_PATH / "dim_hospital.csv"),
            header=True,
            inferSchema=True
        ),

        "dim_providers": spark.read.csv(
            str(DIMENSION_PATH / "dim_providers.csv"),
            header=True,
            inferSchema=True
        ),

        "dim_date": spark.read.csv(
            str(DIMENSION_PATH / "dim_date.csv"),
            header=True,
            inferSchema=True
        )
    }
    
  

     facts = {
        "fact_encounters": spark.read.csv(
            str(FACT_PATH / "fact_encounters.csv"),
            header=True,
            inferSchema=True
        ),

        "fact_observations": spark.read.csv(
            str(FACT_PATH / "fact_observations.csv"),
            header=True,
            inferSchema=True
        ),

        "fact_medications": spark.read.csv(
            str(FACT_PATH / "fact_medications.csv"),
            header=True,
            inferSchema=True
        ),

        "fact_conditions": spark.read.csv(
            str(FACT_PATH / "fact_conditions.csv"),
            header=True,
            inferSchema=True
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

    duplicate_surogate_count = duplicate_surogate.count()
    duplicate_natural_count = (
        duplicate_natural.count() if natural_key and hasattr(duplicate_natural, "count")
        else 0
    )

    if (null_count == 0 and duplicate_surogate_count == 0 and duplicate_natural_count == 0):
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
                       .filter(col("count") > 1)
                       .count())
    print(f"Duplicate Records : {duplicate_count}")

    if null_count == 0 and duplicate_count == 0:
        print(f"SUCCESS: {table_name}")

    else:
       raise ValueError(
            f"Fact validation failed: {table_name}"
        )
    
# --------------------------------------------------
# 5. GOLD LAYER VALIDATION
# --------------------------------------------------

def validate_gold_layer(spark: SparkSession):
    dimensions, facts = load_gold_tables(spark)

    validate_dimension(dimensions["dim_patients"], "dim_patients", "patient_key", "patient_id")
    validate_dimension(dimensions["dim_hospital"], "dim_hospital", "hospital_key", "hospital_id")
    validate_dimension(dimensions["dim_providers"], "dim_providers", "doctor_key", "doctor_id")
    validate_dimension(dimensions["dim_date"], "dim_date", "date_key", "full_date")

    validate_fact(facts["fact_encounters"], "fact_encounters", "encounter_id")
    validate_fact(facts["fact_observations"], "fact_observations", "observation_id")
    validate_fact(facts["fact_medications"], "fact_medications", "med_id")
    validate_fact(facts["fact_conditions"], "fact_conditions", "condition_id")

  

if __name__ == "__main__":
    spark = SparkSession.builder.appName("GoldLayerValidation").getOrCreate()

