import logging
import requests
import json
import datetime
import os
import azure.functions as func
from azure.storage.blob import BlobServiceClient

def main(mytimer: func.TimerRequest) -> None:
    logging.info("YouTube ingestion function triggered")

    # Read secrets from environment variables (never hardcode!)
    API_KEY = os.environ["YOUTUBE_API_KEY"]
    STORAGE_CONNECTION_STRING = os.environ["STORAGE_CONNECTION_STRING"]

    REGIONS = ["US", "GB", "CA", "IN"]
    today = str(datetime.date.today())
    
    blob_service = BlobServiceClient.from_connection_string(STORAGE_CONNECTION_STRING)
    container = blob_service.get_container_client("bronze")

    for region in REGIONS:
        try:
            # Fetch trending videos
            url = (
                f"https://www.googleapis.com/youtube/v3/videos"
                f"?part=snippet,statistics,contentDetails"
                f"&chart=mostPopular"
                f"&regionCode={region}"
                f"&maxResults=50"
                f"&key={API_KEY}"
            )
            response = requests.get(url, timeout=30)
            response.raise_for_status()  # raises error if API call failed
            data = response.json()

            # Upload raw JSON to bronze layer
            blob_path = f"api/raw/{today}/{region}_trending.json"
            container.upload_blob(
                name=blob_path,
                data=json.dumps(data, indent=2),
                overwrite=True
            )
            logging.info(f"SUCCESS: Uploaded {region} — {len(data.get('items', []))} videos → {blob_path}")

        except Exception as e:
            logging.error(f"FAILED for region {region}: {str(e)}")
            raise  # re-raise so Azure marks the run as failed

    logging.info("All regions done!")