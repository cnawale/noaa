#!/bin/bash
set -euo pipefail

start_year=2000
end_year=2025
active_since=2025   # "active" = reported data in this year or later

s3_bucket="s3://1238279551-noaa-weather-data"
s3_prefix="${s3_bucket}/landing/stations/"

base_url="https://www.ncei.noaa.gov/pub/data/ghcn/daily"

cd data/stations/ || { echo "ERROR: data/stations/ not found"; exit 1; }

# Download to a temp file first 
fetch() {
    local url=$1 dest=$2
    wget -q -O "${dest}.tmp" "$url"
    [[ -s "${dest}.tmp" ]] || { echo "ERROR: empty download: $url"; rm -f "${dest}.tmp"; exit 1; }
    mv "${dest}.tmp" "$dest"
}

fetch "${base_url}/ghcnd-stations.txt"  ghcnd-stations.txt
fetch "${base_url}/ghcnd-inventory.txt" ghcnd-inventory.txt

# Keep stations.txt lines whose ID (cols 1-11) is in the given ID list
filter_stations() {
    awk 'NR==FNR {ids[$1]; next} substr($0,1,11) in ids' "$1" ghcnd-stations.txt
}

# Active stations: last reported year >= active_since
filter_stations <(awk -v y="$active_since" '$6 >= y {print $1}' ghcnd-inventory.txt | sort -u) \
    > active_stations.txt

# Stations with data overlapping [start_year, end_year]
filter_stations <(awk -v s="$start_year" -v e="$end_year" '$5 <= e && $6 >= s {print $1}' ghcnd-inventory.txt | sort -u) \
    > "stations_${start_year}_${end_year}.txt"

echo "ghcnd-stations:                  $(wc -l < ghcnd-stations.txt)"
echo "active_stations:                 $(wc -l < active_stations.txt)"
echo "stations_${start_year}_${end_year}:             $(wc -l < "stations_${start_year}_${end_year}.txt")"

# Upload to S3 
aws s3 sync . "$s3_prefix" --only-show-errors
echo "Uploaded to $s3_prefix"