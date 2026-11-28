import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, text, URL

load_dotenv()

Conn = URL.create("postgresql+psycopg2",
                  host=os.getenv('DB_HOST'),
                  port=int(os.getenv('DB_PORT')), 
                  database=os.getenv('DB_NAME'),
                  username=os.getenv('DB_USER'),
                  password=os.getenv('DB_PASSWORD'))

engine =create_engine(Conn)

#a =  f"postgresql+psycopg2://{os.getenv('DB_USER')}:{os.getenv('DB_PASSWORD')}@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}

try:
    with engine.connect() as con:
        con.execute(text('SELECT 10'))
        print("Connection to the database successful!")

except Exception as e:
    print("Error connecting to the database:", e)

finally:
    engine.dispose()