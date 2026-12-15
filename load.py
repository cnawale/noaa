import logging
import tempfile

import polars as pl
import pyarrow.parquet as pq
from google.cloud import bigquery
from helpers import BUCKET, STAGING_PREFIX, bq_client, s3_client, list_keys

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

DATASET, LOCATION = "noaa_weather", "US"
STATIONS_KEY = f"{STAGING_PREFIX}/stations/stations_2000_2025.parquet"
OBSERVATIONS_PREFIX = f"{STAGING_PREFIX}/weather_observations/batches_2000_2025/"

F = bigquery.SchemaField

STATIONS_SCHEMA = [
    F("station_id", "STRING", mode="REQUIRED", description="GHCN station ID (11 chars)"),
    F("latitude", "FLOAT64", description="Decimal degrees"),
    F("longitude", "FLOAT64", description="Decimal degrees"),
    F("elevation", "FLOAT64", description="Meters; null if unknown"),
    F("state", "STRING", description="US/Canada state or province code; null elsewhere"),
    F("name", "STRING", description="Station name"),
    F("gsn", "BOOL", description="Part of the GCOS Surface Network"),
    F("network_class", "STRING", description="HCN, CRN or null"),
    F("wmo_id", "STRING", description="World Meteorological Organization ID; null if none"),
]

OBSERVATIONS_SCHEMA = [
    F("station_id", "STRING", mode="REQUIRED", description="FK to stations.station_id"),
    F("date", "DATE", mode="REQUIRED", description="Observation date"),
    F("prcp", "FLOAT64", description="Precipitation (inches)"),
    F("snow", "FLOAT64", description="Snowfall (inches)"),
    F("snwd", "FLOAT64", description="Snow depth (inches)"),
    F("tmax", "FLOAT64", description="Maximum temperature (°F)"),
    F("tmin", "FLOAT64", description="Minimum temperature (°F)"),
]


def load_table(client, table, keys, schema, **table_options):
    """Replace a BigQuery table with Parquet files from S3: the first file truncates, the rest append.
    Rows with a null in any REQUIRED column are dropped before loading (and counted)."""
    if not keys:
        raise RuntimeError(f"No files to load into {table}")

    required = [field.name for field in schema if field.mode == "REQUIRED"]
    expected = dropped = 0

    for i, key in enumerate(keys):
        job_config = bigquery.LoadJobConfig(
            schema=schema,                                   # enforces REQUIRED over Parquet's nullable columns
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition="WRITE_TRUNCATE" if i == 0 else "WRITE_APPEND",
            **table_options,                                 # partitioning/clustering, applied when the table is created
        )
        # Temp files on disk + streaming filter, so memory stays flat
        with tempfile.NamedTemporaryFile(suffix=".parquet") as raw, \
             tempfile.NamedTemporaryFile(suffix=".parquet") as clean:
            s3_client.download_fileobj(BUCKET, key, raw)
            raw.flush()
            pl.scan_parquet(raw.name).drop_nulls(required).sink_parquet(clean.name)

            total = pq.read_metadata(raw.name).num_rows
            kept = pq.read_metadata(clean.name).num_rows
            with open(clean.name, "rb") as f:
                job = client.load_table_from_file(f, table, job_config=job_config, location=LOCATION).result()

        # job.output_rows is the row count BigQuery itself reports for this load, returned the moment
        # the job finishes. client.get_table(table).num_rows is cached table metadata and can lag behind
        # a large load by several seconds, so it's not safe to check against right away.
        expected += kept
        dropped += total - kept
        if total != kept:
            logging.warning("%s: dropped %d rows with null %s", key, total - kept, "/".join(required))
        if job.output_rows != kept:
            raise RuntimeError(f"{key}: load job reported {job.output_rows} rows, expected {kept}")
        logging.info("Loaded %s (%d rows)", key, kept)

    logging.info("%s: %d rows from %d files, %d rows dropped", table, expected, len(keys), dropped)


def main():
    client = bq_client()
    dataset = bigquery.Dataset(f"{client.project}.{DATASET}")
    dataset.location = LOCATION
    client.create_dataset(dataset, exists_ok=True)

    load_table(client, f"{client.project}.{DATASET}.stations", [STATIONS_KEY], STATIONS_SCHEMA)
    load_table(client, f"{client.project}.{DATASET}.weather_observations",
               list(list_keys(OBSERVATIONS_PREFIX, suffix=".parquet")), OBSERVATIONS_SCHEMA,
               time_partitioning=bigquery.TimePartitioning(type_="MONTH", field="date"),
               clustering_fields=["station_id"])


if __name__ == "__main__":
    main()