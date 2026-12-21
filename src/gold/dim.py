from pathlib import Path
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import *
from configure.config import silver_parquet_path, dim_gold_layer, silver_csv_path, spark


gold_path = dim_gold_layer
silver_csv_file = silver_csv_path
gold_path.mkdir(parents=True, exist_ok=True)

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
        #creating surrogate key for patient dimension table
        dim_patients = (dim_patients
                                    .withColumn("patient_key",
                                                row_number().over(Window.orderBy("patient_id")        
                                                )
                        )
        )
        dim_patients = dim_patients.select(
            "patient_key",
            *[column for column in dim_patients.columns if column != "patient_key"]
        )

        dim_patients.show()
        dim_patients_pdf = dim_patients.toPandas()
        dim_patients_pdf["age"] = dim_patients_pdf["age"].astype("Int64")
        dim_patients_pdf.to_csv(
            str(gold_path / "dim_patients.csv"), index=False
        )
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

        dim_hospital = (dim_hospital
                        .withColumn("hospital_key",  
                                    row_number().over(Window.orderBy("hospital_id")
                            )
                        )
        )
        dim_hospital = dim_hospital.select(
            "hospital_key",
            *[column for column in dim_hospital.columns 
              if column != "hospital_key"]
        )
        dim_hospital.show()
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

        dim_providers = (dim_providers
                         .withColumn("doctor_key",
                                     row_number().over(Window.orderBy("doctor_id")
                                     )
                                         )
        )
        dim_providers = dim_providers.select(
            "doctor_key",
            *[column for column in dim_providers.columns 
              if column != "doctor_key"]
        )
                          
        dim_providers.show()
        dim_providers.toPandas().to_csv(str(gold_path / "dim_providers.csv"),index=False)
        

        return dim_providers
    except Exception as e:
        print(e)

def create_dim_date(df : Path) -> DataFrame | None:
    if df.name != "encounters_silver.csv":
        return None

    encounters = spark.read.csv(str(df), header=True, inferSchema=True)
    dates = (
        encounters
        .select(
            try_to_date(trim(col("visit_date")), "dd-MM-yyyy").alias("full_date")
        )
        .filter(col("full_date").isNotNull())
    )

    date_range = dates.agg(
        min("full_date").alias("min_date"),
        max("full_date").alias("max_date")
    ).first()
    if date_range["min_date"] is None or date_range["max_date"] is None:
        raise ValueError(f"No valid visit_date values found in {df}")

    dim_date = (
        spark.range(1)
        .select(
            explode(
                sequence(
                    lit(date_range["min_date"]),
                    lit(date_range["max_date"]),
                    expr("INTERVAL 1 DAY")
                )
            ).alias("full_date")
        )

        .withColumn("date_key", date_format(col("full_date"), "yyyyMMdd").cast("int"))

        .withColumn("full_date_display", date_format(col("full_date"), "MM-dd-yyyy"))
        
        .withColumn("year", year(col("full_date")))
        
        .withColumn("quarter", quarter(col("full_date")))
        
        .withColumn("month", month(col("full_date")))
        
        .withColumn("month_name", date_format(col("full_date"), "MMMM"))
        
        .withColumn("day", dayofmonth(col("full_date")))
        
        .withColumn("day_of_week", dayofweek(col("full_date")))
        
        .withColumn("day_name", date_format(col("full_date"), "EEEE"))
        
        .withColumn(
            "is_weekend",
            when(dayofweek(col("full_date")).isin(1, 7), 1).otherwise(0)
        )
        
        .select(
            "date_key", "full_date", "full_date_display", "year", "quarter",
            "month", "month_name", "day", "day_of_week", "day_name", "is_weekend"
        )
        .orderBy("full_date")
    )

    dim_date.toPandas().to_csv(str(dim_gold_layer / "dim_date.csv"),index=False)

if __name__ == '__main__':
    for csv in silver_csv_file.glob('*csv'):
        patient_dim_table(csv)
        hospital_dim_table(csv)
        providers_dim_table(csv)
        create_dim_date(csv)
