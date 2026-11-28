import csv
import gzip
from pathlib import Path

BASE_DIR = Path(__file__).parent
SOURCE_FILE = BASE_DIR / "services-2023.csv.gz"

# output files
HERA_FILE = BASE_DIR / "hera_all.csv.gz"
ARTEMIS_FILE = BASE_DIR / "artemis_jan_jun.csv.gz"
ATHENA_FILE = BASE_DIR / "athena_jul_dec.csv.gz"

# original column positions
STOP_ID = 8
SERVICE_ID = 0
SERVICE_DATE = 1
SERVICE_TYPE = 2
STATION_CODE = 9

OUTPUT_HEADER = ["stop_id", "service_id", "service_date",  "service_type", "station_code"]

def main():
    counts = {
        "hera": 0,
        "artemis": 0,
        "athena": 0,
        "skipped": 0
    }

    with (
        gzip.open(SOURCE_FILE, "rt", encoding="utf-8", newline="") as source,
        gzip.open(HERA_FILE, "wt", encoding="utf-8", newline="") as hera,
        gzip.open(ARTEMIS_FILE, "wt", encoding="utf-8", newline="") as artemis,
        gzip.open(ATHENA_FILE, "wt", encoding="utf-8", newline="") as athena
    ):
        reader = csv.reader(source)

        # skip original header
        next(reader)

        hera_writer = csv.writer(hera)
        artemis_writer = csv.writer(artemis)
        athena_writer = csv.writer(athena)

        hera_writer.writerow(OUTPUT_HEADER)
        artemis_writer.writerow(OUTPUT_HEADER)
        athena_writer.writerow(OUTPUT_HEADER)

        for row in reader:
            service_date = row[SERVICE_DATE]

            output_row = [
                row[STOP_ID],
                row[SERVICE_ID],
                service_date,
                row[SERVICE_TYPE],
                row[STATION_CODE]
            ]

            # Hera receives every record
            hera_writer.writerow(output_row)
            counts["hera"] += 1

            # Artemis receives January through June
            if "2023-01-01" <= service_date <= "2023-06-30":
                artemis_writer.writerow(output_row)
                counts["artemis"] += 1

            # Athena receives July through December
            elif "2023-07-01" <= service_date <= "2023-12-31":
                athena_writer.writerow(output_row)
                counts["athena"] += 1

            else:
                counts["skipped"] += 1

    print("\nDATASET PROCESSING COMPLETE")
    print("---------------------------")
    print("Hera records:", counts["hera"])
    print("Artemis records:", counts["artemis"])
    print("Athena records:", counts["athena"])
    print("Records outside 2023:", counts["skipped"])
    print(
        "Fragment total:",
        counts["artemis"] + counts["athena"]
    )

if __name__ == "__main__":
    main()
