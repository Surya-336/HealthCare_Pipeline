import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from dotenv import load_dotenv
from sqlalchemy import create_engine, inspect, text, URL
from configure.config import dim_gold_layer , facts_gold_layer
import pandas as pd

load_dotenv(PROJECT_ROOT / ".env")

Connection = URL.create("postgresql+psycopg2",
                  host=os.getenv('DB_HOST'),
                  port=int(os.getenv('DB_PORT')), 
                  database=os.getenv('DB_NAME'),
                  username=os.getenv('DB_USER'),
                  password=os.getenv('DB_PASSWORD')
                )


engine =create_engine(Connection)

#a =  f"postgresql+psycopg2://{os.getenv('DB_USER')}:{os.getenv('DB_PASSWORD')}@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}

#Path for Dimension and Fact Table

Dim_table = dim_gold_layer
Fact_table = facts_gold_layer


# Dimension tables - load first
dimension_tables = [
    "dim_date",
    "dim_hospital",
    "dim_patients",
    "dim_providers"
]

# Fact tables - load after dimensions
fact_tables = [
    "fact_encounters",
    "fact_conditions",
    "fact_medications",
    "fact_observations"
]

def load_table(table_name):
    if table_name in dimension_tables:
        csv_path = Dim_table / f"{table_name}.csv"
        table_type = "Dimension"

    elif table_name in fact_tables:
        csv_path = Fact_table / f"{table_name}.csv"
        table_type = "Fact"
        
    else:
        raise ValueError(f"Unknown table: {table_name}")

    if not csv_path.exists():
        raise FileNotFoundError(f"{table_type} table CSV not found: {csv_path}")

    df = pd.read_csv(csv_path)

    
    if "age" in df.columns:
        df["age"] = df["age"].astype("Int64")
        
    if "full_date" in df.columns:
        df["full_date"] = pd.to_datetime(df["full_date"]).dt.date


    print(f"Rows : {len(df)}")
    print(f"Columns : {len(df.columns)}")

    #Loading to the postgresql db

    inspector = inspect(engine)
    table_exists = inspector.has_table(table_name, schema="public")

    if table_exists:
        with engine.begin() as connection:
            connection.execute(text(f'TRUNCATE TABLE public."{table_name}"'))
        df.to_sql(
            name=table_name,
            con=engine,
            schema="public",
            if_exists="append",
            index=False,
            chunksize=500,
        )
    else:
        df.to_sql(
            name=table_name,
            con=engine,
            schema="public",
            if_exists="replace",
            index=False,
            chunksize=500,
        )

    print(f"{table_type}_Table {table_name} loaded successfully into PostgreSQL database.")
    

    
def main():

    try:
        # Test database connection
        with engine.connect() as connection:
            print("Connected to PostgreSQL!")
            print("Database:", connection.execute(
                text("SELECT current_database()")
            ).scalar())

        # Load dimension tables
        print("\n========== DIMENSION TABLES ==========")

        for table in dimension_tables:
            load_table(table)

        # Load fact tables
        print("\n========== FACT TABLES ==========")

        for table in fact_tables:
            load_table(table)

        print("\n========== LOADING COMPLETED ==========")

        # Verify record counts
        with engine.connect() as connection:

            for table in dimension_tables + fact_tables:

                result = connection.execute(
                    text(f'SELECT COUNT(*) FROM public."{table}"')
                )

                print(f"{table}: {result.scalar()} records")

    except Exception as e:
        print("Loading failed:", e)
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
