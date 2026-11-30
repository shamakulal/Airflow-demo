
import json
import re
from pathlib import Path


def clean_text(value):
    """Remove extra spaces from text."""
    if not isinstance(value, str):
        return ""
    return " ".join(value.split())


def capitalize_title(title):
    """Capitalize the first letter, preserving the rest."""
    title = clean_text(title)
    return title[:1].upper() + title[1:]


def to_camel_case(text):
    """Convert text into camelCase."""
    words = re.findall(r"[a-zA-Z0-9]+", text)

    if not words:
        return ""

    return words[0].lower() + "".join(
        word.capitalize() for word in words[1:]
    )


# Step 1: Locate latest raw JSON file
raw_folder = Path("data/raw")

raw_files = sorted(
    raw_folder.glob("*.json"),
    key=lambda file: file.stat().st_mtime,
    reverse=True
)

if not raw_files:
    raise FileNotFoundError("No raw JSON files found")

raw_file = raw_files[0]

# Step 2: Read raw data
with raw_file.open("r", encoding="utf-8") as file:
    data = json.load(file)

# Step 3: Transform and clean records
processed_records = []
seen_ids = set()

for record in data.get("results", []):

    original_title = clean_text(record.get("title"))

    # Skip records without a title
    if not original_title:
        continue

    record_id = record.get("id")

    # Remove duplicate records
    if record_id and record_id in seen_ids:
        continue

    if record_id:
        seen_ids.add(record_id)

    processed_record = {
        "id": record_id,
        "original_title": original_title,
        "title": capitalize_title(original_title),
        "title_camel_case": to_camel_case(original_title),
        "publication_year": record.get("publication_year"),
        "type": clean_text(record.get("type")),
        "doi": clean_text(record.get("doi")).lower() or None
    }

    processed_records.append(processed_record)

# Step 4: Save processed data
processed_folder = Path("data/processed")
processed_folder.mkdir(parents=True, exist_ok=True)

output_file = processed_folder / "openalex_processed.json"

with output_file.open("w", encoding="utf-8") as file:
    json.dump(
        processed_records,
        file,
        indent=2,
        ensure_ascii=False
    )

print("Transformation completed!")
print("Total processed records:", len(processed_records))
print("Output file:", output_file)
