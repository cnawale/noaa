# NOAA Daily Weather Pipeline

A batch pipeline that loads daily weather observations from NOAA's [Global Historical Climatology Network Daily (GHCN-Daily)](https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily) into BigQuery. It covers 2000 to 2025 and about 90,000 stations worldwide.

```mermaid
flowchart LR
    NOAA[NOAA GHCN-Daily] -->|station_extract.sh<br>extract.sh| L[S3 landing/<br>raw TXT and CSV]
    L -->|extract.py<br>transform.py| S[S3 staging/<br>Parquet]
    S -->|load.py| BQ[BigQuery<br>noaa_weather]
```

| Step | Script | What it does |
|---|---|---|
| 1 | `station_extract.sh` | Downloads the station list and inventory, keeps stations with data between 2000 and 2025, and uploads the files to S3 |
| 2 | `extract.sh` | Downloads one CSV of observations per station (5 at a time) and uploads it to S3 |
| 3 | `extract.py` | Parses the fixed-width station file into Parquet and uploads it to S3 |
| 4 | `transform.py` | Combines the station CSVs into typed Parquet files of up to 10,000 stations each, and reports any files it skipped |
| 5 | `load.py` | Loads both datasets into BigQuery and checks row counts |

`helpers.py` holds the shared configuration and the S3 and BigQuery clients.

## Setup

You need:

- Python 3.13+ and [uv](https://docs.astral.sh/uv/)
- Bash 4.3+, `wget`, and the AWS CLI
- AWS credentials that can read, write and list an S3 bucket
- A Google Cloud project with BigQuery enabled

The scripts expect a `data/` folder **next to** the repo, not inside it:

```
project/
├── noaa/               # this repo
├── data/
│   └── stations/
└── noaa-loader.json    # optional Google Cloud service account key
```

```bash
mkdir -p project/data/stations && cd project
git clone https://github.com/cnawale/noaa.git
cd noaa && uv sync && cd ..
```

**S3 bucket:** the name is hardcoded. Change it to your own in `helpers.py` (`BUCKET`) and in both shell scripts (`s3_bucket`).

**BigQuery credentials:** put a service account key at `project/noaa-loader.json`, or leave it out and run `gcloud auth application-default login`. The account needs to create datasets and tables and run load jobs. Never commit the key.

## Running the pipeline

Run the shell scripts from `project/`, because they look for `data/` in the current directory:

```bash
bash noaa/station_extract.sh
bash noaa/extract.sh
```

Then run the Python scripts from the repo:

```bash
cd noaa
uv run extract.py
uv run transform.py
uv run load.py
```

`extract.sh` makes one request per station, so expect a long run. It is safe to stop and restart: stations already in S3 are skipped. Each station's result is appended to `data/logs/download_log+2000_2025.csv` as `ok`, `no_data`, `download_error`, `upload_error` or `skipped_exists`. Stations that returned no data are not stored, so they are requested again on the next run.

## BigQuery tables

Both tables are in the `noaa_weather` dataset (US location). `load.py` replaces their contents on every run.

### `stations`

| Column | Type | Description |
|---|---|---|
| `station_id` | STRING | GHCN station ID (11 characters) |
| `latitude`, `longitude` | FLOAT64 | Decimal degrees |
| `elevation` | FLOAT64 | Meters; null if unknown |
| `state` | STRING | US state or Canadian province code; null elsewhere |
| `name` | STRING | Station name |
| `gsn` | BOOL | Part of the GCOS Surface Network |
| `network_class` | STRING | `HCN`, `CRN` or null |
| `wmo_id` | STRING | World Meteorological Organization ID; null if none |

### `weather_observations`

One row per station per day, partitioned by month on `date` and clustered by `station_id`.

| Column | Type | Description |
|---|---|---|
| `station_id` | STRING | Joins to `stations.station_id` |
| `date` | DATE | Observation date |
| `prcp` | FLOAT64 | Precipitation (inches) |
| `snow` | FLOAT64 | Snowfall (inches) |
| `snwd` | FLOAT64 | Snow depth (inches) |
| `tmax`, `tmin` | FLOAT64 | Maximum and minimum temperature (°F) |

A null measurement means the station did not report it that day. Many stations report only some of these measurements.

Example: the highest temperature at each Arizona station since 2020. Filtering on `date` limits how much data the query scans.

```sql
SELECT s.name, MAX(o.tmax) AS max_temp_f
FROM noaa_weather.weather_observations AS o
JOIN noaa_weather.stations AS s USING (station_id)
WHERE s.state = 'AZ'
  AND o.date >= '2020-01-01'
  AND o.tmax IS NOT NULL
GROUP BY s.station_id, s.name
ORDER BY max_temp_f DESC;
```

## Data checks

- `extract.py` stops if the station file contains duplicate IDs.
- `transform.py` skips files it can't use and writes them to `staging/skipped/skipped_2000_2025.csv` in S3, with one of these reasons: `S3_ERROR`, `NOT_NOAA_CSV` (such as an HTML error page), `PARSE_ERROR` or `HEADER_ONLY`.
- `load.py` drops and counts rows with no `station_id` or `date`, and stops if BigQuery reports a different row count than expected.

### Re-downloading bad files

`extract.sh` skips any station that already has a file in S3, so bad files must be deleted before they can be downloaded again. From the repo, with your own bucket name:

```bash
BUCKET=your-bucket-name

# List the bad files (header-only files are valid, just empty)
aws s3 cp "s3://$BUCKET/staging/skipped/skipped_2000_2025.csv" - \
  | awk -F, 'NR>1 && $2!="HEADER_ONLY" {print $1}' > redo_keys.txt

# Check redo_keys.txt, then delete those files from S3
xargs -a redo_keys.txt -I{} aws s3 rm "s3://$BUCKET/{}"
```

Then run `extract.sh`, `transform.py` and `load.py` again. The `redo_keys.txt` in this repo is the list from an earlier run.

## Data source

Data comes from NOAA's National Centers for Environmental Information (NCEI): the [GHCN-Daily station files](https://www.ncei.noaa.gov/pub/data/ghcn/daily/) and the [Access Data Service API](https://www.ncei.noaa.gov/access/services/data/v1).
