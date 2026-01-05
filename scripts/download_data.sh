#!/usr/bin/env bash
set -euo pipefail

MONTH="${1:-2023-07}"

RAW_DIR="data/raw"
mkdir -p "${RAW_DIR}"

TRIP_URL="https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_${MONTH}.parquet"
ZONE_URL="https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

echo "Downloading: ${TRIP_URL}"
curl -L "${TRIP_URL}" -o "${RAW_DIR}/yellow_tripdata_${MONTH}.parquet"

echo "Downloading: ${ZONE_URL}"
curl -L "${ZONE_URL}" -o "${RAW_DIR}/taxi_zone_lookup.csv"

echo "Done. Files in ${RAW_DIR}/"
