from pathlib import Path
from pyspark.sql import DataFrame
from pyspark.sql.functions import *
from configure.config import facts_gold_layer, silver_csv_path, spark


gold_path = facts_gold_layer
silver_csv_file = silver_csv_path
gold_path.mkdir(parents=True, exist_ok=True)


def encounters_fact_table(df : Path) -> DataFrame | None:

    if df.name != 'encounters_silver.csv':
        return None

    encounters = spark.read.csv(str(df),header=True, inferSchema=True)

    encounters.show()
    encounters.printSchema()
   
    fact_encounters = (encounters
                       .select(
        "encounter_id","patient_id",
        "hospital_id",
        "doctor_id","visit_date",
        "visit_type","cost"
    ).dropDuplicates(subset=["encounter_id"]) )

    fact_encounters.show(3)

    fact_encounters.toPandas().to_csv(str(facts_gold_layer / "fact_encounters.csv"),index=False)

    print("Successfully saved to the gold layer")

def observations_fact_table(df : Path) -> DataFrame | None:

    if df.name != 'observations_silver.csv':
        return None

    observations = spark.read.csv(str(df),header=True,inferSchema=True)
    observations.show(2)
    observations.printSchema()

    fact_observations = (observations
                         .select(
                             "observation_id", "patient_id", "encounter_id",
                             "bp_rating", "heart_rate_bpm", "temp_in_celcius",
                             "systolic_bp", "diastolic_bp", "fever_flag", 
                             "tachycardia_flag", "hypertension_flag"
                         ).dropDuplicates(subset=["observation_id"]))

    fact_observations.show()

    fact_observations.toPandas().to_csv(str(facts_gold_layer /
                                             "fact_observations.csv"),index=False)

    print("Successfully returned to the Gold Layer")


def medications_fact_table(df : Path) -> DataFrame | None:

    if df.name != "medications_silver.csv":
        return None

    medications = spark.read.csv(str(df),
                                 header=True, inferSchema=True)

    medications.show()
    medications.printSchema()

    fact_medications = medications.select(
                        "med_id","patient_id",
                        "encounter_id","medicine","days").dropDuplicates(subset=["med_id"])

    fact_medications.toPandas().to_csv(str(facts_gold_layer / 
                                           "fact_medications.csv"),index=False)
    print("Successfully saved in the gold layer")

def conditions_fact_table(df : Path) -> DataFrame | None:

    if df.name != "conditions_silver.csv":
        return None

    conditions = spark.read.csv(str(df),
                                header=True, inferSchema=True)
    conditions.show()
    conditions.printSchema()

    fact_conditions = conditions.select(
        "condition_id","patient_id","encounter_id","diagnosis_name","treatment_status"
    )

    fact_conditions.toPandas().to_csv(str(facts_gold_layer /
                                           "fact_conditions.csv"),index=False)

    print("Successfully saved to the gold layer")
    

if __name__ == '__main__':
    for c in silver_csv_file.glob('*.csv'):
       #encounters_fact_table(c)
       #observations_fact_table(c)
       #medications_fact_table(c)
       conditions_fact_table(c)