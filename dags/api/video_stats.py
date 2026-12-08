import requests
import json

import os
from dotenv import load_dotenv
from datetime import date
from airflow.decorators import task

load_dotenv(dotenv_path="./.env")

API_KEY = os.getenv("API_KEY")
CHANNEL_HANDLE = "MrBeast"
maxresults = 50

@task
def get_playlist_id():
    try:
        url = f"https://youtube.googleapis.com/youtube/v3/channels?part=contentDetails&forHandle={CHANNEL_HANDLE}&key={API_KEY}"
    
        response = requests.get(url)

        response.raise_for_status()  # Raise an exception for HTTP errors

        data = response.json()
        #print(json.dumps(data, indent=4))

        channel_items = data['items'][0]
        playlist_id = channel_items ['contentDetails']['relatedPlaylists']['uploads']

        return playlist_id
    except requests.RequestException as e:
        raise e

@task
def get_video_ids(playlist_id):

    video_ids = []

    page_token = None

    base_url = f"https://youtube.googleapis.com/youtube/v3/playlistItems?part=contentDetails&maxResults={maxresults}&playlistId={playlist_id}&key={API_KEY}"

    try:
        while True:
            url = base_url 

            if page_token:
                url += f"&pageToken={page_token}"
            
            response = requests.get(url)

            response.raise_for_status()  # Raise an exception for HTTP errors

            data = response.json()

            for item in data['items']:
                video_id = item['contentDetails']['videoId']
                video_ids.append(video_id)

            page_token = data.get('nextPageToken')

            if not page_token:
                break
        
        return video_ids
        
    except requests.RequestException as e:
        raise e

@task
def extract_video_data(video_ids):

    extracted_data = []

    def batch_list(video_ids_list, batch_size):
        for i in range(0, len(video_ids_list), batch_size):
            yield video_ids_list[i:i + batch_size]

    try:
        for batch in batch_list(video_ids, maxresults):
            video_ids_str = ",".join(batch)
            url = f"https://youtube.googleapis.com/youtube/v3/videos?part=snippet,contentDetails,statistics&id={video_ids_str}&key={API_KEY}"

            response = requests.get(url)
            response.raise_for_status()  # Check if the request was successful

            data = response.json()

            for item in data.get("items", []):
                video_id = item["id"]
                snippet = item["snippet"]
                contentDetails = item["contentDetails"]
                statistics = item["statistics"]

                video_data = {
                    "video_id": video_id,
                    "title": snippet["title"],
                    "publishedAt": snippet["publishedAt"],
                    "duration": contentDetails["duration"],
                    "viewCount": statistics.get("viewCount", 0),
                    "likeCount": statistics.get("likeCount", 0),
                    "dislikeCount": statistics.get("dislikeCount", 0),
                    "commentCount": statistics.get("commentCount", 0)
                }
                extracted_data.append(video_data)
        return extracted_data

    except requests.exceptions.RequestException as e:
        print("Request failed:", e)

@task
def save_to_json(extracted_data):
    filepath = f"./data/YT_data_{date.today()}.json"

    with open(filepath, "w", encoding="utf-8") as json_file:
        json.dump(extracted_data, json_file, indent=4, ensure_ascii=False)

if __name__ == "__main__":
    playlist_id = get_playlist_id()
    video_ids = get_video_ids(playlist_id)
    extracted_data = extract_video_data(video_ids)
    save_to_json(extracted_data)