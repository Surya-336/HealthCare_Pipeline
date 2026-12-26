import pandas as pd
from pathlib import Path
import os
import json


project_root = Path(__file__).resolve().parent.parent.parent
source_path = project_root / "data" / "raw"

bronze_path = project_root / "data" / "bronze" / "csv"


bronze_path.mkdir(parents=True, exist_ok=True)

def extract_data():

    print("extracting the file from the source folder ")

    # csv files source folder path
    print("Source Folder:", source_path )

    # csv files destination file path
    print("Bronze Folder:", bronze_path)

    for files in source_path.glob('*csv'):
        #print(f"processing file: {files}")

        try:
            #extracting the data from the csv file
            df = pd.read_csv(files,dtype=str)

            #saving the files in the bronze folder
            bronze_file = bronze_path / files.name
            #print("Bronze File",bronze_file)

            df.to_csv(bronze_file, index=False)


            #creating the MetaData information of the files

            metadata = {
                "Source_File" : files.name,
                "Total_Records" : len(df),
                "Total_Columns" : len(df.columns),
                "Extraction_Time" : pd.Timestamp.now().strftime('%d-%m-%Y %H-%M-%S')   
                
                }
            #print("MetaData Information:",metadata)
        
            #assigning the file path to store the metadata file
            metadata_filepath =  bronze_path / (files.stem + "_metainfo.json")

            #saving the metadata information in the json file
            with open(metadata_filepath, 'w') as f:
                json.dump(metadata, f, indent=4)

        except Exception as e:
            print(f"Error occurred while extracting data: {e}")






if __name__ == "__main__":
    extract_data()