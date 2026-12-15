import logging

import polars as pl
from helpers import DATA_DIR, STAGING_PREFIX, upload_file

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

START_YEAR, END_YEAR = 2000, 2025
SUFFIX = f"{START_YEAR}_{END_YEAR}"

INPUT_PATH = DATA_DIR / "stations" / f"stations_{SUFFIX}.txt"
OUTPUT_PATH = DATA_DIR / "parquet" / f"stations_{SUFFIX}.parquet"
STATIONS_KEY = f"{STAGING_PREFIX}/stations/{OUTPUT_PATH.name}"

def parse_line(line: str) -> dict:
    line = line.rstrip("\n").ljust(85)
    elevation = float(line[31:37])

    return {
        "station_id": line[0:11].strip(),
        "latitude": float(line[12:20]),
        "longitude": float(line[21:30]),
        "elevation": None if elevation == -999.9 else elevation,   # GHCN missing sentinel
        "state": line[38:40].strip() or None,
        "name": line[41:71].strip(),
        "gsn": line[72:75].strip() == "GSN",
        "network_class": line[76:79].strip() or None,               # "HCN", "CRN" or None
        "wmo_id": line[80:85].strip() or None,
    }

def main():
    with open(INPUT_PATH, encoding="utf-8") as f:
        df = pl.DataFrame([parse_line(line) for line in f if line.strip()], infer_schema_length=None)

    assert df["station_id"].is_unique().all(), "duplicate station_id in stations file"

    logging.info("Stations: %d | GSN: %d | null elevation: %d",
                 df.height, df["gsn"].sum(), df["elevation"].null_count())
    logging.info("Network class:\n%s", df["network_class"].value_counts())

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(OUTPUT_PATH)
    logging.info("Saved %s", OUTPUT_PATH)

    upload_file(OUTPUT_PATH, STATIONS_KEY)

if __name__ == "__main__":
    main()