from dotenv import load_dotenv  

load_dotenv()

import boto3
from datetime import datetime
import os

BUCKET_NAME = "data-lake-do-murilo"
RAW_PREFIX = "Raw/Local/CSV"
TODAY = datetime.now().strftime("%Y/%m/%d")

def upload_csv_to_s3(file_name, data_type):
    s3 = boto3.client('s3')
    s3_key = f"{RAW_PREFIX}/{data_type}/{TODAY}/{file_name}"
    
    try:
        s3.upload_file(
            f"/data/{file_name}",
            BUCKET_NAME,
            s3_key
        )
        print(f"Arquivo {file_name} enviado para S3://{BUCKET_NAME}/{s3_key}")
    except Exception as e:
        print(f"Erro ao enviar {file_name}: {str(e)}")

if __name__ == "__main__":
    upload_csv_to_s3("movies.csv", "Movies")
    upload_csv_to_s3("series.csv", "Series")