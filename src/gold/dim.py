import os
from pathlib import Path
from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from configure.config import silver_parquet_path, dim_gold_layer, silver_csv_path

silver_path = silver_parquet_path
gold_path = dim_gold_layer
siler_csv_file = silver_csv_path
gold_path.mkdir(parents=True, exist_ok=True)
spark = (SparkSession.
         builder.
         appName('GoldLayer')
         .getOrCreate())


def patient_dim_table(df: Path) -> DataFrame | None:
    try:
        if df.name != 'patients_silver.csv':
            return None

        patients = spark.read.csv(str(df), 
                                  header=True,inferSchema=True)
        
        patients.show(5)
        patients.printSchema()
        dim_patients = (patients.select(
            "patient_id",
            "patient_name",
            "age",
            "gender",
            "city_name",
            "state_name",
            "gender_code"
            )
                )        
        (dim_patients.toPandas()
        .to_csv(str(gold_path / "dim_patients.csv"), index=False))
        print("successfully saved")

        return dim_patients
    
    except Exception as e:
        print(e)

def hospital_dim_table(df: Path) -> DataFrame | None:


    try:
        if df.name != 'hospital_silver.csv':
            return None

        hospital = spark.read.csv(str(df),
                                   header=True, inferSchema=True)
        hospital.show(5)
        hospital.printSchema()

        dim_hospital = hospital.select(
            "hospital_id",
            "hospital_name",
            "city"
        )

        dim_hospital.toPandas().to_csv(str(gold_path / "dim_hospital.csv"),index=False)

        return dim_hospital
    except Exception as e:
        print(e)

def providers_dim_table(df: Path) -> DataFrame | None:

    try:
        if df.name != 'providers_silver.csv':
            return None
        providers = spark.read.csv(str(df),
                                    header=True,inferSchema=True)
        providers.show(3)
        providers.printSchema()

        dim_providers = providers.select(
            "doctor_id",
            "doctor_name",
            "specialty_name",
            "hospital_id"
        )

        dim_providers.toPandas().to_csv(str(gold_path / "dim_providers.csv"),index=False)
        

        return dim_providers
    except Exception as e:
        print(e)


if __name__ == '__main__':
    for csv in siler_csv_file.glob('*csv'):
        patient_dim_table(csv)
        hospital_dim_table(csv)
        providers_dim_table(csv)
