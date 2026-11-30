
import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="first_openalex_pipeline",
    description="My first Airflow pipeline using OpenAlex API",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["openalex", "learning", "etl"],
)
def first_openalex_pipeline():

    # TASK 1: Start pipeline
    @task
    def start_pipeline():
        print("OpenAlex pipeline started!")

    # TASK 2: Extract data from OpenAlex
    @task
    def extract_openalex_data():

        url = (
            "https://api.openalex.org/works"
            "?filter=publication_year:2024"
            "&per-page=5"
        )

        request = Request(
            url,
            headers={"User-Agent": "OpenAlexAirflowLearning/1.0"},
        )

        with urlopen(request, timeout=30) as response:
            data = json.loads(response.read().decode("utf-8"))

        raw_folder = Path("/opt/airflow/data/raw")
        raw_folder.mkdir(parents=True, exist_ok=True)

        filename = (
            "openalex_"
            + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
            + ".json"
        )

        file_path = raw_folder / filename

        with open(file_path, "w", encoding="utf-8") as file:
            json.dump(data, file, indent=2, ensure_ascii=False)

        print("OpenAlex data successfully downloaded!")
        print(f"Total records: {len(data['results'])}")
        print(f"Saved file: {file_path}")

        return str(file_path)

    # TASK 3: Finish pipeline
    @task
    def finish_pipeline(file_path: str):
        print("OpenAlex pipeline completed!")
        print(f"Raw data location: {file_path}")

    start = start_pipeline()
    raw_file = extract_openalex_data()
    finish = finish_pipeline(raw_file)

    start >> raw_file
    raw_file >> finish


first_openalex_pipeline()
