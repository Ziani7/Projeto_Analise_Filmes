import boto3
import csv
import json
import os
import requests
from datetime import datetime

s3 = boto3.client("s3")
tmdb_api_key = os.environ["TMDB_API_KEY"]

def lambda_handler(event, context):
    bucket_name = "data-lake-do-murilo"
    key = event["key"]

    response = s3.get_object(Bucket=bucket_name, Key=key)
    content = response["Body"].read().decode("utf-8").splitlines()
    reader = csv.DictReader(content)

    filmes = []
    for row in reader:
        tmdb_id = row["id"]
        url = f"https://api.themoviedb.org/3/movie/{tmdb_id}?api_key={tmdb_api_key}"
        r = requests.get(url)
        if r.status_code == 200:
            data = r.json()
            filme = {
                "id": data.get("id"),
                "title": data.get("title"),
                "runtime": data.get("runtime"),
                "vote_average": data.get("vote_average"),
                "vote_count": data.get("vote_count"),
                "popularity": data.get("popularity"),
                "budget": data.get("budget"),
                "revenue": data.get("revenue"),
                "release_date": data.get("release_date"),
                "genres": [genre["name"] for genre in data.get("genres", [])]
            }
            filmes.append(filme)

    hoje = datetime.today()
    path_destino = f"Raw/TMDB/JSON/{hoje.year}/{hoje.month:02d}/{hoje.day:02d}/{os.path.basename(key)
                                                                                .replace('.csv', '.json')}"

    s3.put_object(
        Bucket=bucket_name,
        Key=path_destino,
        Body=json.dumps(filmes),
        ContentType="application/json"
    )

    return {
        "statusCode": 200,
        "body": f"Arquivo {key} processado com sucesso e salvo em {path_destino}"
    }