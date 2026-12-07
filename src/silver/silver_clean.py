import os
import sys
from dotenv import load_dotenv
from pathlib import Path
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from .util import check_special_characters, clean_columnnames, trim_string_columns,check_nulls_in_column
load_dotenv()

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

PROJECT_ROOT = Path(os.environ["PROJECT_ROOT"])
BRONZE_PATH = Path(os.environ["BRONZE_PATH"])
#PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
#Bronze_PATH = PROJECT_ROOT / "data" / "bronze" / "csv"


silver = PROJECT_ROOT / "data" / "silver" / "csv"
silver_layer = PROJECT_ROOT / "data" / "silver" / "parquet_files"
silver.mkdir(parents=True, exist_ok=True)

# / --------------------------------------------------------------------- /
# Creating the SparkSession to Run Pyspark.

spark = (SparkSession.builder.appName("CleanPyspark")
    .master("local[*]")
    .getOrCreate())

# / ---------------------------------------------------------------------------------- /

# / ----------------------------------------------------------------------------------------------------------- /

def patient_silver(file: Path) -> DataFrame | None:

    try:
        if file.name != "patients.csv":
            return None
        
        df_patients = (
            spark.read.format("csv")
            .option("header", True)
            .option("inferSchema",False)
            .load(str(file))
        )

        df_patients.show(5)
        df_patients.printSchema()
        #print(f"Rows:{df_patients.count()},Columns:{len(df_patients.columns)}")

        df_patients = clean_columnnames(df_patients)

        df_patients = trim_string_columns(df_patients)

        patient_schema = {
              "patient_id":IntegerType(),
              "name":StringType(),
              "age":IntegerType(),
              "gender":StringType(),
              "city":StringType(),
              "state":StringType()
        }

        for column, dtype in patient_schema.items():
              df_patients = (df_patients
                              .withColumn(column,col(column).cast(dtype))
                              )
        df_patients.printSchema()


        df_patients = (df_patients.withColumnRenamed("name", "patient_name")                              
                                  .withColumnRenamed("city","city_name")
                                  .withColumnRenamed("state","state_name") 
                                  .withColumn("patient_name",initcap("patient_name"))
                                       
                       )
        
        #df_patients = df_patients.dropDuplicates()
        #print(f"Rows:{df_patients.count()},Columns:{len(df_patients.columns)}")

        # ------------------------------

        df_patients = df_patients.withColumn("patient_id",col("patient_id").cast(IntegerType()))\
                                 .withColumn("age",col("age").cast(IntegerType()))

        #checking the null values

        null_check = check_nulls_in_column(df_patients)
        null_check.show()


        df_patients = df_patients.withColumn(
                                            "gender_code",
                                            when(col("gender") == "Male","M")
                                            .when(col("gender") == "Female","F")
                                            .otherwise(None)
                                            )
        
        #df_patients.select("gender_code").distinct().show()
        #creating the flags for age missing rows
        
        df_patients = (df_patients
                               .withColumn("name_missing_flag",
                                           when(col("patient_name").isNull(),1).otherwise(0)
                                           .cast(IntegerType()))
                               .withColumn("age_missing_flag",
                                          when(col("age").isNull(),1).otherwise(0)
                                          .cast(IntegerType()))
                                .withColumn("gender_missing_flag",
                                            when(col("gender").isNull(),1).otherwise(0)
                                            .cast(IntegerType()))
                                 .withColumn("city_missing_flag",
                                             when(col("city_name").isNull(),1).otherwise(0)
                                             .cast(IntegerType()))
                                  .withColumn("state_missing_flag",
                                              when(col("state_name").isNull(),1).otherwise(0)
                                              .cast(IntegerType())) 
                              )
                               
        df_patients = df_patients.orderBy(col("patient_id").asc())
        df_patients.printSchema()

        patients_pdf = df_patients.toPandas()
        patients_pdf["age"] = patients_pdf["age"].astype("Int64")
        patients_pdf.to_csv(silver / f"{file.stem}_silver.csv", index=False)
        print("successfully saved as csv in the silver layer!")

        patients_pdf.to_parquet(silver_layer / f"{file.stem}_silver.parquet", index=False)

        return patients_pdf
              
    except Exception as e:
      print(f"Error occurred while cleaning data: {e}")
      
# / -------------------------------------------------------------------------- /

def hospital_silver(file : Path) -> DataFrame | None:

       try:        
            if file.name != "hospitals.csv":
                    return None
          
            df_hospital = (
                            spark.read.format('csv')
                           .option("header",True)
                           .option("inferSchema",False)
                           .load(str(file))
                           )

            df_hospital.show(5)
            df_hospital.printSchema()

            row_count = df_hospital.count()
            column_count = len(df_hospital.columns)

            
            Hospital_schema  = {
                  "hospital_id":IntegerType(),
                  "hospital_name":StringType(),
                  "city":StringType()
            }

            #.Standardize the Column Names
            df_hospital = df_hospital.toDF(*[col.strip().lower().replace(" ","_")
                  for col in df_hospital.columns])

            for column, dtype in Hospital_schema.items():
                  df_hospital = (df_hospital
                                 .withColumn(column,col(column).cast(dtype))
                                 .withColumn(column,col(column).cast(dtype))
                                 .withColumn(column,col(column).cast(dtype))
                  )
            df_hospital.printSchema()
                
            print(f"rows:{row_count} , columns:{column_count}")

            #trim and standardize the columns
            df_hospital = trim_string_columns(df_hospital)\
                           .withColumn("city",initcap("city"))
          

            #print("checking for special characters")
            df_hospital = check_special_characters(df_hospital)

            df_hospital.toPandas().to_csv(silver/f"{file.stem}_silver.csv",index=False)
            
            hospital_pdf = df_hospital.toPandas()
            hospital_pdf.to_parquet(silver_layer / f"{file.stem}_silver.parquet", index=False)
            print("successfully saved as Parquet file")

            return df_hospital
       
       except Exception as e:
                print(f"Error occurred while cleaning data: {e}")

# / ------------------------------------------------------------------------------

def medications_silver(file : Path) -> DataFrame | None:

     try:
          if file.name != "medications.csv":
                return None
          
          medications_schema = StructType([
                          StructField("med_id",IntegerType(),True),
                          StructField("patient_id",IntegerType(),True),
                          StructField("encounter_id",IntegerType(),True),
                          StructField("medicine",StringType(),True),
                          StructField("days",IntegerType(),True) 
                                                          ])
          df_medications = (
                            spark.read.format('csv') 
                            .option("header",True)
                            .schema(medications_schema)
                            .load(str(file))
                            )    
          
          #trim the string columns
          df_medications = trim_string_columns(df_medications)

          #check the null values in a dataframe 

          null_check = check_nulls_in_column(df_medications)
          null_check.show()


          #create flags for the null contains columns

          df_medications = df_medications.withColumn('medicine',trim(initcap('medicine')))
          df_medications = df_medications.withColumn(
               "days",
               when(col("days") > 0, col("days").cast(IntegerType())).otherwise(lit(None))
          )
          df_medications = (df_medications
                            .withColumn("medicine_missing_flag",
                                          when(col("medicine").isNull(),1).otherwise(0).cast(IntegerType()))
                            .withColumn("days_missing_flag",
                                          when(col("days").isNull(),1).otherwise(0).cast(IntegerType()))
                              )

          df_medications.show()
          df_medications.select(col('medicine')).distinct().show()
          df_medications.printSchema()


          #saving the final file 
          df_medications.toPandas().to_csv(str(silver/"medications_silver.csv"),index=False)
          print("saved the csv file to the silver layer")

          medications_pdf = df_medications.toPandas()
          medications_pdf.to_parquet(silver_layer / f"{file.stem}_silver.parquet",index=False)
          print("Successfully saved as a parquet file")

          return df_medications

     except Exception as e:
           print(f"Error occurred while cleaning data: {e}")     

# / ----------------------------------------------------------------------------------

def conditions_silver(file : Path) -> DataFrame:
    try:
         if file.name != "conditions.csv":
               return None

         #1.Defining the Schema For the Table
         conditions_schema = StructType([
               StructField("id",IntegerType(),True),
               StructField("patient_id",IntegerType(),True),
               StructField("encounter_id",IntegerType(),True),
               StructField("condition",StringType(),True),
               StructField("status",StringType(),True)

         ])

         #2. Reading the Data from the Bronze file
         df_conditions = (
                            spark.read.format('csv')
                            .option("header",True)
                            .schema(conditions_schema)
                            .load(str(file))
                            )
         
         df_conditions.show(5)
         df_conditions.printSchema()

         #3. Renaming the columns
         df_conditions = (df_conditions
                          .withColumnRenamed("id","condition_id")
                          .withColumnRenamed("condition","diagnosis_name")
                          .withColumnRenamed("status","treatment_status")
                          
             )
        
         #4. check initial info
         print("before the Cleaning Process")
         print(f"Total Rows:{df_conditions.count()}")
         df_conditions.printSchema()

         #5. remove the spaces from columns:
         df_conditions = trim_string_columns(df_conditions)
         
         #6. checking null values in dataframe   
         null_counts = check_nulls_in_column(df_conditions)

         null_counts.show()

         #creating flags_columns for null containing columns
         df_conditions = (df_conditions
                                        .withColumn("diagnosis_flag",
                                                  when(col("diagnosis_name").isNull(),1)
                                                  .otherwise(0))
                                        .withColumn("treatment_flag",
                                                    when(col("treatment_status").isNull(),1)
                                                    .otherwise(0))        
                                                        )
            
         #8. Standardize the record into captialize and remove unwanted characters
         
         df_conditions = (    df_conditions
                              .withColumn('diagnosis_name',
                                          initcap(trim(col('diagnosis_name'))))
                              .withColumn("diagnosis_name",
                                          regexp_replace(col("diagnosis_name"), r"[^a-zA-Z ]", "")
                              )
                              .withColumn("diagnosis_name",
                                          regexp_replace(col("diagnosis_name"), r"\s+", " "))
                              .withColumn("treatment_status",
                                          initcap(regexp_replace(trim(col("treatment_status")), r"[^a-zA-Z]", ""))
                              )       
                        )   
         df_conditions.select("diagnosis_name").distinct().show()                  
         
         df_conditions.toPandas().to_csv(str(silver/"conditions_silver.csv"),index=False)

         print("Data written to csv file successfully.") 

         conditions_pdf = df_conditions.toPandas()
         conditions_pdf.to_parquet(silver_layer / f"{file.stem}_silver.parquet",index=False) 

         print("successfully saved as parquet file in silver layer")   

         return df_conditions 
                              
    except Exception as e:
            print(f"Error occurred while cleaning data: {e}")

# / -------------------------------------------------------------------------------

def providers_silver(file):

      try:
          if file.name != "providers.csv":
                return None

  
          df_providers = spark.read.format('csv')\
                         .option("header",True)\
                         .option("inferSchema",False)\
                         .load(str(file))

         
          df_providers.show(10)
          df_providers.printSchema()

          #2. standardize the columns and define dtypes

          df_providers = clean_columnnames(df_providers)

          df_providers = df_providers\
            .withColumn("doc_id",col("doc_id").cast(IntegerType()))\
            .withColumn("hospital_id",col("hospital_id").cast(IntegerType()))
        
          
          #3.Trim the strings and remove unwanted characters from the columns
          df_providers = trim_string_columns(df_providers)

          df_providers =(df_providers
                         .withColumn("doctor_name",
                                    regexp_replace(col("doctor_name"), r"(?i)^dr\.?\s*",""))  
                        )                    
          #4. Renaming the columns in the dataframe.

          df_providers = (df_providers
                              .withColumnRenamed("doc_id","doctor_id")
                              .withColumnRenamed("specialty","specialty_name"))
          df_providers.printSchema()
          df_providers.show(5)
         

          df_providers.toPandas().to_csv(silver/f"{file.stem}_silver.csv",index=False)
          print("Successfully saved as a csv file in silver layer")

          providers_pdf = df_providers.toPandas()
          providers_pdf.to_parquet(silver_layer / f"{file.stem}_silver.parquet",index=False)
          return df_providers
      
      except Exception as e:
            print(f"Error occurred while cleaning data: {e}")

# / -------------------------------------------------------------------------------

def encounters_silver(file):

      try:
            if file.name != "encounters.csv":
                  return None

            #2. Reading the file from bronze layer
            df_encounters = spark.read.format('csv')\
                              .option("header",True)\
                              .option("inferSchema",False)\
                              .load(str(file))
            
            df_encounters.show(5)
            df_encounters.printSchema()

            #3. standardize the column names
            df_encounters = clean_columnnames(df_encounters)
            df_encounters.show(5)

            #4. trim the string columns 
            df_encounters = trim_string_columns(df_encounters)
            df_encounters.show(2)
            date_value = trim(col("visit_date"))

            df_encounters.agg(
                  count(when(date_value.rlike(r"^\d{2}/\d{2}/\d{4}$"), 1)).alias("dd/MM/yyyy"),
                  count(when(date_value.rlike(r"^\d{4}-\d{2}-\d{2}$"), 1)).alias("yyyy-MM-dd"),
            ).show()

            #5. --------------------------
            ENCOUNTERS_SCHEMA = {
                  "encounter_id":IntegerType(),
                  "patient_id":IntegerType(),
                  "hospital_id":IntegerType(),
                  "doc_id":IntegerType(),
                  "visit_date":StringType(),
                  "visit_type":StringType(),
                  "price":DecimalType(10,2)

            }

            for column, dtype in ENCOUNTERS_SCHEMA.items():
                  if column == "visit_date":
                        parsed_date = coalesce(
                              try_to_date(trim(col(column)), "yyyy-MM-dd"),
                              try_to_date(trim(col(column)), "dd/MM/yyyy")
                        )

                        df_encounters = df_encounters.withColumn(
                              column, parsed_date ) # date_format(parsed_date, "dd/MM/yyyy")
                  else:
                        df_encounters = df_encounters.withColumn(
                              column, col(column).cast(dtype)
                        )
      
            date_check = df_encounters.agg(
                              count(when(date_value.rlike(r"^\d{2}/\d{2}/\d{4}$"), 1)).alias("dd/MM/yyyy"),
                              count(when(date_value.rlike(r"^\d{4}-\d{2}-\d{2}$"), 1)).alias("yyyy-MM-dd"),
                        )
            date_check.show()

#           -------------------------------------------------------------------------            

            #6. Renaming the column names and replace
            df_encounters = df_encounters.withColumnRenamed("doc_id","doctor_id")\
                                          .withColumnRenamed("price","cost")\
                                          .withColumn("visit_date",date_format(col("visit_date"),"dd-MM-yyyy"))\
                                          .withColumn("visit_type",initcap(trim(col("visit_type"))))\
                                          .withColumn("cost",
                                                      when(col("cost") > 0, bround(col("cost"), 2))
                                                      .otherwise(lit(None))
                                                      .cast(DecimalType(10,2))
)
                                          
                                          
            #- ----------------------------
            new_date  =  df_encounters.agg(
            #             count(when(date_value.rlike(r"^\d{2}/\d{2}/\d{4}$"), 1)).alias("dd/MM/yyyy"),
            #           count(when(date_value.rlike(r"^\d{4}-\d{2}-\d{2}$"), 1)).alias("yyyy-MM-dd"),
                         count(when(col("visit_date").rlike(r"^\d{2}-\d{2}-\d{4}$"), 1)).alias("dd-MM-yyyy")
                        )
            new_date.show()
            # ------------------------------
            
            Nullcheck1 = check_nulls_in_column(df_encounters)
            Nullcheck1.show()

            #Handling the Nulls to create flag columns

            df_encounters = (df_encounters
                             .withColumn("cost_missing_flag",
                                         when(col("cost").isNull(),1).otherwise(0)
                                         .cast(IntegerType()))
                             .withColumn("missing_date",
                                         when(col("visit_date").isNull(),1).otherwise(0)
                                         .cast(IntegerType()))
                              .withColumn("missing_visit",
                                          when(col("visit_type").isNull(),1).otherwise(0)
                                          .cast(IntegerType()))
                             )

            df_encounters.printSchema()
            
            df_encounters.toPandas().to_csv( silver / f"{file.stem}_silver.csv", index=False )
            print("Successfully saved as csv file")

            encounters_pdf = df_encounters.toPandas()
            encounters_pdf.to_parquet(silver_layer / 
                                     f"{file.stem}_silver.parquet",index=False)
            
            print("Successfully saved as a parquetfile")
          
            return df_encounters  

      except Exception as e:
            print(f"Error occurred while cleaning data: {e}")           
            

# / ------------------------------------------------------------------------------ /

def observations_silver(file):

      try:
            if file.name != "observations.csv":
                  return None
            
            my_schema = StructType([
                  StructField("Obs_id",IntegerType(),True),
                  StructField("patient_id",IntegerType(),True),
                  StructField("encounter_id",IntegerType(),True),
                  StructField("blood_pressure",StringType(),True),
                  StructField("heart_rate",IntegerType(),True),
                  StructField("temperature",DoubleType(),True)
            ])
            
            df_observations = spark.read.format('csv')\
                              .option("header",True)\
                              .schema(my_schema)\
                              .load(str(file))
            df_observations.show(5)
            df_observations.printSchema()

            #2. trim and Rename Columns
            df_observations = trim_string_columns(df_observations)

            df_observations = df_observations.withColumnRenamed("Obs_id","observation_id")\
                                             .withColumnRenamed("blood_pressure","bp_rating")\
                                             .withColumnRenamed("heart_rate","heart_rate_bpm")\
                                             .withColumnRenamed("temperature","temp_in_celcius")
            

            #3. creating additional 2 columns using the exisiting Bp_Rating column

            df_observations = (df_observations
                  .withColumn("bp_rating",regexp_replace(col("bp_rating"),"-","/"))
                  .withColumn("systolic_bp",split(col("bp_rating"),"/").getItem(0).cast(IntegerType()))
                  .withColumn("diastolic_bp",split(col("bp_rating"),"/").getItem(1).cast(IntegerType()))

            )

            #4. null checks
            null_check = check_nulls_in_column(df_observations)
            null_check.show()

            #5. create flag for the nulls values columns if null 1 or 0

            df_observations = (df_observations
            .withColumn("bp_missing_flag",
                        when(col("bp_rating").isNull(),1).otherwise(0))

                .withColumn("heart_rate_flag",
                         when(col("heart_rate_bpm").isNull(),1).otherwise(0))

              .withColumn("temperate_flag",
                          when(col("temp_in_celcius").isNull(),1).otherwise(0))
            )
            df_observations.show()

            #6. Remove implausible measurements before deriving health flags
            df_observations = (df_observations
                              .withColumn("heart_rate_bpm",
                                          when((col("heart_rate_bpm") >= 30) &
                                               (col("heart_rate_bpm") <= 220),
                                               col("heart_rate_bpm")).otherwise(lit(None)))
                              .withColumn("temp_in_celcius",
                                          when((col("temp_in_celcius") >= 30) &
                                               (col("temp_in_celcius") <= 45),
                                               col("temp_in_celcius")).otherwise(lit(None)))
                              )

            #7. creating Healthflags columns for fever, tachycardia, hypertension
            df_observations = (df_observations
                              .withColumn("fever_flag",
                                          when(col("temp_in_celcius")>=38,1).otherwise(0))

                              .withColumn("tachycardia_flag",
                                          when(col("heart_rate_bpm")>=100,1).otherwise(0))

                              .withColumn("hypertension_flag",
                                          when(
                                          (col("systolic_bp")>=140) |
                                          (col("diastolic_bp")>=90),1)
                                          .otherwise(0)  )
                              )
            df_observations.show()
            df_observations.printSchema()

            #7. saving the silver file in both csv and parquet 
            
            df_observations.toPandas()\
                  .to_csv(silver / f"{file.stem}_silver.csv", index=False)
            print("Successfully saved as csv file")

            observations_pdf = df_observations.toPandas()
            observations_pdf.to_parquet(silver_layer /
                                        f"{file.stem}_silver.parquet",index=False)
            print("Successfully saved as a parquet file")
            
            return df_observations

      except Exception as e:
            print(f"Error occurred while cleaning data: {e}")


if __name__ == "__main__":
    for table in BRONZE_PATH.glob('*.csv'):
        #patient_silver(table)
        #hospital_silver(table)
        #medications_silver(table)
        conditions_silver(table)
        #providers_silver(table)
        encounters_silver(table)
        #observations_silver(table)
    #test = spark.read.format("csv").option("header",True).load(r"data\silver\csv\patients_silver.csv")
    #test.show()
    #test.printSchema()