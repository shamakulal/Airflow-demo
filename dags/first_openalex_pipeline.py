
import json
import re
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.request import Request, urlopen

import pendulum
from airflow.sdk import (
    dag,
    task,
    Param,
    get_current_context,
    TaskGroup,
)


@dag(
    dag_id="first_openalex_pipeline",
    description="OpenAlex ETL pipeline",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["openalex", "etl"],
    params={
        "per_page": Param(5, type="integer", minimum=1, maximum=100),
    },
)
def first_openalex_pipeline():

    # TASK 1: START
    @task
    def start_pipeline():
        print("OpenAlex pipeline started!")

    # TASK 2: EXTRACT
    @task(
        retries=2,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=5),
    )
    def extract_openalex_data(year: int):

        context = get_current_context()
        limit = context["params"]["per_page"]
        if year == 2022:
            raise ValueError("Testing Airflow retry mechanism")
        url = (
            "https://api.openalex.org/works"
            f"?filter=publication_year:{year}"
            f"&per-page={limit}"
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
            f"openalex_{year}_"
            + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
            + ".json"
        )

        raw_file = raw_folder / filename

        with raw_file.open("w", encoding="utf-8") as file:
            json.dump(data, file, indent=2, ensure_ascii=False)

        print(f"Year: {year}")
        print("Extracted records:", len(data["results"]))
        print("Raw file:", raw_file)

        return str(raw_file)

    # TASK 3: TRANSFORM
    @task
    def transform_openalex_data(raw_file_path: str):

        with open(raw_file_path, "r", encoding="utf-8") as file:
            data = json.load(file)

        processed_records = []
        seen_ids = set()

        for record in data.get("results", []):

            title = record.get("title") or ""
            title = " ".join(title.split())

            if not title:
                continue

            record_id = record.get("id")

            if record_id and record_id in seen_ids:
                continue

            if record_id:
                seen_ids.add(record_id)

            words = re.findall(r"[^\W_]+", title, flags=re.UNICODE)

            camel_case = (
                words[0].lower()
                + "".join(word.capitalize() for word in words[1:])
                if words else ""
            )

            processed_records.append({
                "id": record_id,
                "original_title": title,
                "title": title[:1].upper() + title[1:],
                "title_camel_case": camel_case,
                "publication_year": record.get("publication_year"),
                "type": record.get("type"),
                "doi": (record.get("doi") or "").lower() or None,
            })

        processed_folder = Path("/opt/airflow/data/processed")
        processed_folder.mkdir(parents=True, exist_ok=True)

        output_name = (
            Path(raw_file_path).stem.replace(
                "openalex_", "openalex_processed_", 1
            ) + ".json"
        )

        output_file = processed_folder / output_name

        with output_file.open("w", encoding="utf-8") as file:
            json.dump(
                processed_records,
                file,
                indent=2,
                ensure_ascii=False,
            )

        print("Processed records:", len(processed_records))
        print("Processed file:", output_file)

        return str(output_file)
    
    # TASK 4: DATA QUALITY VALIDATION
    @task
    def validate_openalex_data(processed_file_path: str):

        print("Starting data quality validation")

        with open(processed_file_path, "r", encoding="utf-8") as file:
            records = json.load(file)

        # Check 1: JSON must contain a list
        if not isinstance(records, list):
            raise ValueError("Output must contain a JSON list")

        # Check 2: Output must not be empty
        if not records:
            raise ValueError("No processed records found")

        # Check 3: Every record must have required fields
        for index, record in enumerate(records):

            if not record.get("id"):
                raise ValueError(f"Record {index} has no ID")

            if not record.get("title"):
                raise ValueError(f"Record {index} has no title")

            if not isinstance(record.get("publication_year"), int):
                raise ValueError(
                    f"Record {index} has an invalid publication year"
                )

        print("Total validated records:", len(records))
        print("Data quality validation PASSED")

        return processed_file_path
    
    # TASK 5: FINISH
    @task
    def finish_pipeline(validated_file_paths):

        print("ETL pipeline completed successfully!")

        for file_path in validated_file_paths:
            print("Validated output:", file_path)

    # TASK GROUP 1: EXTRACTION
    with TaskGroup(group_id="extraction_group") as extraction_group:

        raw_files = extract_openalex_data.expand(
            year=[2022, 2023, 2024]
        )

    # TASK GROUP 2: TRANSFORMATION
    with TaskGroup(group_id="transformation_group") as transformation_group:

        processed_files = transform_openalex_data.expand(
            raw_file_path=raw_files
        )

    # TASK 4: VALIDATION
    validated_files = validate_openalex_data.expand(
        processed_file_path=processed_files
    )

    # TASK 5: FINISH
    start = start_pipeline()
    finish = finish_pipeline(validated_files)

    start >> extraction_group
    extraction_group >> transformation_group
    transformation_group >> validated_files
    validated_files >> finish

first_openalex_pipeline()
