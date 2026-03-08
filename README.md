# Spotify Playlist Data Pipeline

## Project Overview
This project builds a mini data pipeline using Airflow to fetch Spotify playlist data, clean it, and create a summary report.

## Dataset Source
JSON file: https://raw.githubusercontent.com/rushi4git/spotify-playlist-data/refs/heads/main/spotify_playlist.json

## How to Run
1. Install dependencies:
   pip install -r requirements.txt
2. Start Airflow:
   airflow db init
   airflow webserver -p 8081
   airflow scheduler
3. Open browser: http://localhost:8081
4. Trigger DAG: `spotify_playlist_dag`
5. Output files:
  - playlist_raw.csv
  - playlist_transformed.csv
  - top_tracks_report.csv
  - popularity_summary.csv

## Example Output
Top 5 Tracks:
| track_name      | artist_name     | popularity |
| --------------- | --------------- | ---------- |
| Blinding Lights | The Weeknd      | 98         |
| Shape of You    | Ed Sheeran      | 97         |
| Tum Hi Ho       | Arijit Singh    | 95         |
| Believer        | Imagine Dragons | 94         |
| Sunflower       | Post Malone     | 94         |
