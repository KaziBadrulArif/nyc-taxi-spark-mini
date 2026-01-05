param(
  [Parameter(Mandatory=$true)]
  [string]$Month
)

$RawDir = "data/raw"
New-Item -ItemType Directory -Force -Path $RawDir | Out-Null

$TripUrl = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_$Month.parquet"
$ZoneUrl = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

Write-Host "Downloading: $TripUrl"
Invoke-WebRequest -Uri $TripUrl -OutFile "$RawDir/yellow_tripdata_$Month.parquet"

Write-Host "Downloading: $ZoneUrl"
Invoke-WebRequest -Uri $ZoneUrl -OutFile "$RawDir/taxi_zone_lookup.csv"

Write-Host "Done. Files in $RawDir/"
