#!/bin/bash

max_jobs=5

start_year=2000
end_year=2025

file="stations/stations_2000_2025.txt"

s3_bucket="s3://1238279551-noaa-weather-data"
s3_prefix="${s3_bucket}/landing/weather_observations_${start_year}_${end_year}/"

logdir="logs"
log="${logdir}/download_log+${start_year}_${end_year}.csv"

count=0

cd data || { echo "ERROR: data/ directory not found"; exit 1; }
mkdir -p "$logdir"
[[ -f "$log" ]] || echo "station_id,status,rows" > "$log"

# Scratch space for in-flight downloads; each file is deleted right after upload
tmpdir=$(mktemp -d)
trap 'rm -rf "$tmpdir"' EXIT

# Fail fast if credentials / bucket access are missing
aws sts get-caller-identity > /dev/null 2>&1 || { echo "ERROR: no AWS credentials"; exit 1; }

# One listing of what is already in S3 (used to resume instead of re-downloading)
aws s3 ls "$s3_prefix" --recursive > "$tmpdir/s3_listing.txt" 2> "$tmpdir/s3_err.txt"
rc=$?
if [[ $rc -gt 1 ]]; then
    echo "ERROR: could not list $s3_prefix"
    cat "$tmpdir/s3_err.txt"
    exit 1
fi

declare -A already_in_s3
while read -r _ _ _ key; do
    id=${key##*/}
    id=${id%.csv}
    [[ -n "$id" ]] && already_in_s3["$id"]=1
done < "$tmpdir/s3_listing.txt"
echo "Found ${#already_in_s3[@]} stations already in S3"

while IFS= read -r line; do

    [[ -z "$line" || "$line" =~ ^# ]] && continue
    count=$((count + 1))
    station_id=${line:0:11}

    if [[ -n "${already_in_s3[$station_id]}" ]]; then
        echo "${station_id},skipped_exists," >> "$log"
        continue
    fi

    echo "Downloading Data Station $count: $line"
    (
        tmpfile="${tmpdir}/${station_id}.csv"
        rows=0
        status="ok"

        if ! wget --quiet --tries=2 --timeout=15 \
            -O "$tmpfile" \
            "https://www.ncei.noaa.gov/access/services/data/v1?dataset=daily-summaries&stations=${station_id}&dataTypes=TMAX,TMIN,PRCP,SNOW,SNWD&startDate=${start_year}-01-01&endDate=${end_year}-12-31&units=standard"; then
            status="download_error"
        else
            [[ -s "$tmpfile" ]] && rows=$(($(wc -l < "$tmpfile") - 1))
            if [[ "$rows" -le 0 ]]; then
                rows=0
                status="no_data"
            fi
        fi

        # Only stations with real data rows are stored in S3
        if [[ "$status" == "ok" ]]; then
            if ! aws s3 cp "$tmpfile" "${s3_prefix}${station_id}.csv" --only-show-errors; then
                status="upload_error"
            fi
        fi

        rm -f "$tmpfile"
        echo "${station_id},${status},${rows}" >> "$log"
    ) &

    while (( $(jobs -rp | wc -l) >= max_jobs )); do
        wait -n
    done
done < "$file"

wait
echo "All downloads completed."
awk -F',' 'NR>1 {print $2}' "$log" | sort | uniq -c