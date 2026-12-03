
import json
import re
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.request import Request, urlopen
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pendulum
from airflow.sdk import (
    dag,
    task,
    Param,
    Variable,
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
        
        api_url = Variable.get("openalex_api_url")

        per_page = int(
            Variable.get("openalex_per_page", default="5")
        )
        
        # url = (
        #     "https://api.openalex.org/works"
        #     f"?filter=publication_year:{year}"
        #     f"&per-page={limit}"
        # )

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
    def validate_openalex_data(processed_file_paths: list):

        print("Starting advanced data quality validation")

        expected_years = {2022, 2023, 2024}
        minimum_records_per_year = 1

        found_years = set()
        records_per_year = {}
        seen_ids = {}
        total_records = 0

        for file_path in processed_file_paths:

            filename = Path(file_path).name

            match = re.search(
                r"openalex_processed_(\d{4})_",
                filename
            )

            if not match:
                raise ValueError(
                    f"Cannot identify publication year: {filename}"
                )

            year = int(match.group(1))

            if year in found_years:
                raise ValueError(
                    f"Duplicate output file found for year {year}"
                )

            found_years.add(year)
            # TEST: Simulate missing 2023 output
            # if year == 2023:
            #     continue

            with open(file_path, "r", encoding="utf-8") as file:
                records = json.load(file)
            
            # # TEST: Introduce a duplicate ID
            # if year == 2023 and len(records) > 1:
            #     records[1]["id"] = records[0]["id"]

            if not isinstance(records, list):
                raise ValueError(
                    f"Invalid JSON structure for year {year}"
                )

            if not records:
                raise ValueError(
                    f"No records found for year {year}"
                )

            records_per_year[year] = len(records)

            for index, record in enumerate(records):

                record_id = record.get("id")
                title = record.get("title")
                publication_year = record.get("publication_year")

                if not record_id:
                    raise ValueError(
                        f"Missing ID in year {year}, record {index}"
                    )

                if not title:
                    raise ValueError(
                        f"Missing title in year {year}, record {index}"
                    )

                if not isinstance(publication_year, int):
                    raise ValueError(
                        f"Invalid publication year in year {year}"
                    )

                if publication_year != year:
                    raise ValueError(
                        f"Year mismatch in {filename}: "
                        f"record says {publication_year}"
                    )

                if record_id in seen_ids:
                    raise ValueError(
                        f"Duplicate OpenAlex ID: {record_id}. "
                        f"Found in {seen_ids[record_id]} and {filename}"
                    )

                seen_ids[record_id] = filename
                total_records += 1

        # CHECK 1: MISSING YEARS
        missing_years = expected_years - found_years

        if missing_years:
            raise ValueError(
                f"Missing publication years: {sorted(missing_years)}"
            )

        # CHECK 2: STATISTICAL THRESHOLD
        for year in sorted(expected_years):

            count = records_per_year.get(year, 0)

            if count < minimum_records_per_year:
                raise ValueError(
                    f"Year {year} has only {count} records"
                )

        print("Records per year:", records_per_year)
        print("Total records:", total_records)
        print("Unique OpenAlex IDs:", len(seen_ids))
        print("Duplicate records: 0")
        print("Missing years: 0")
        print("Data quality validation PASSED")

        validated_paths = [
            str(file_path) for file_path in processed_file_paths
        ]

        return validated_paths
    @task
    def load_to_postgres(processed_file_paths):
        import json
        from pathlib import Path

        hook = PostgresHook(
            postgres_conn_id="openalex_postgres"
        )

        insert_sql = """
            INSERT INTO publications (
                id,
                title,
                original_title,
                publication_year,
                type,
                doi
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (id)
            DO UPDATE SET
                title = EXCLUDED.title,
                original_title = EXCLUDED.original_title,
                publication_year = EXCLUDED.publication_year,
                type = EXCLUDED.type,
                doi = EXCLUDED.doi;
        """

        total_loaded = 0

        with hook.get_conn() as conn:
            with conn.cursor() as cursor:

                for file_path in processed_file_paths:
                    with open(file_path, "r", encoding="utf-8") as file:
                        records = json.load(file)

                    for record in records:
                        cursor.execute(
                            insert_sql,
                            (
                                record["id"],
                                record["title"],
                                record.get("original_title"),
                                record["publication_year"],
                                record.get("type"),
                                record.get("doi"),
                            ),
                        )

                        total_loaded += 1

        print(f"Total records loaded into PostgreSQL: {total_loaded}")

        return total_loaded
    # TASK 5: FINISH
    @task
    def finish_pipeline(loaded_count):

        print("ETL pipeline completed successfully!")

        print(f"Total records loaded into PostgreSQL: {loaded_count}")

    @task
    def get_openalex_years():
        years = Variable.get(
            "openalex_years",
            deserialize_json=True
        )

        print(f"Publication years: {years}")

    return years

    # GET YEARS FROM AIRFLOW VARIABLES
    years = get_openalex_years()

    # TASK GROUP 1: EXTRACTION
    with TaskGroup(group_id="extraction_group") as extraction_group:

        raw_files = extract_openalex_data.expand(
            year=years
        )

    # TASK GROUP 2: TRANSFORMATION
    with TaskGroup(group_id="transformation_group") as transformation_group:

        processed_files = transform_openalex_data.expand(
            raw_file_path=raw_files
        )


    # TASK 4: VALIDATION
    validated_files = validate_openalex_data(
        processed_file_paths=processed_files
    )


    # TASK 5: LOAD INTO POSTGRESQL
    loaded_count = load_to_postgres(validated_files)


    # TASK 6: FINISH
    start = start_pipeline()
    finish = finish_pipeline(loaded_count)


    # TASK DEPENDENCIES
    start >> years >> extraction_group
    extraction_group >> transformation_group
    transformation_group >> validated_files
        

first_openalex_pipeline()
