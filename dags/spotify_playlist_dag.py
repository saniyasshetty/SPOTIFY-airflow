from datetime import datetime, timedelta
import pandas as pd
import requests
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
import os
import ast

# Default DAG args
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

OUTPUT_DIR = "/opt/airflow/output"
os.makedirs(OUTPUT_DIR, exist_ok=True)

URL = "https://raw.githubusercontent.com/rushi4git/spotify-playlist-data/refs/heads/main/spotify_playlist.json"

def extract_data():
    response = requests.get(URL)
    data = response.json()
    df = pd.DataFrame(data)
    df.to_csv(f"{OUTPUT_DIR}/playlist_raw.csv", index=False)
    print(f"Saved raw CSV to {OUTPUT_DIR}/playlist_raw.csv")
    print("Columns in raw CSV:", df.columns)

def transform_data():
    df = pd.read_csv(f"{OUTPUT_DIR}/playlist_raw.csv")

    # Convert 'tracks' string to dictionary
    df['tracks'] = df['tracks'].apply(ast.literal_eval)

    # Extract columns from the dictionary
    df['track_name'] = df['tracks'].apply(lambda x: x.get('track_name', 'Unknown'))
    df['artist_name'] = df['tracks'].apply(lambda x: x.get('artist_name', 'Unknown'))
    df['album_name'] = df['tracks'].apply(lambda x: x.get('album_name', 'Unknown'))
    df['duration_ms'] = df['tracks'].apply(lambda x: x.get('duration_ms', 0))
    df['release_date'] = df['tracks'].apply(lambda x: x.get('release_date', None))
    df['popularity'] = df['tracks'].apply(lambda x: x.get('popularity', 0))

    # Transformations
    df["duration_minutes"] = df["duration_ms"] / 60000
    df["release_year"] = pd.to_datetime(df["release_date"], errors="coerce").dt.year

    # Popularity category
    def popularity_category(p):
        if p <= 40:
            return "Low"
        elif p <= 70:
            return "Medium"
        else:
            return "High"

    df["popularity_category"] = df["popularity"].apply(popularity_category)

    # Remove duplicates
    df.drop_duplicates(subset=["track_name", "artist_name"], inplace=True)

    df.to_csv(f"{OUTPUT_DIR}/playlist_transformed.csv", index=False)
    print(f"Saved transformed CSV to {OUTPUT_DIR}/playlist_transformed.csv")

def load_data():
    # Confirm the files exist
    files = ["playlist_raw.csv", "playlist_transformed.csv"]
    for f in files:
        path = os.path.join(OUTPUT_DIR, f)
        if os.path.exists(path):
            print(f"{f} exists ✅")
        else:
            print(f"{f} missing ❌")

# **New Task: Generate a summary report**
def generate_report():
    df = pd.read_csv(f"{OUTPUT_DIR}/playlist_transformed.csv")

    # Top 10 tracks by popularity
    top_tracks = df.sort_values("popularity", ascending=False).head(10)
    top_tracks.to_csv(f"{OUTPUT_DIR}/top_tracks_report.csv", index=False)
    print(f"Saved top tracks report to {OUTPUT_DIR}/top_tracks_report.csv")

    # Popularity category counts
    popularity_summary = df["popularity_category"].value_counts().reset_index()
    popularity_summary.columns = ["popularity_category", "count"]
    popularity_summary.to_csv(f"{OUTPUT_DIR}/popularity_summary.csv", index=False)
    print(f"Saved popularity summary to {OUTPUT_DIR}/popularity_summary.csv")

# Define DAG
with DAG(
    dag_id="spotify_playlist_dag",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["spotify"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data
    )

    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data
    )

    load_task = PythonOperator(
        task_id="load_data",
        python_callable=load_data
    )

    report_task = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report
    )

    extract_task >> transform_task >> load_task >> report_task

globals()["spotify_playlist_dag"] = dag