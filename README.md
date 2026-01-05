# NYC Taxi Mini Spark Project (PySpark)

A compact **Spark ETL + analytics** pipeline using the official **NYC TLC Yellow Taxi** trip records (Parquet) and the official taxi zone lookup table.

You’ll:
- Download **one month** of Yellow taxi trips + the **taxi zone lookup** table
- Build a **Silver** cleaned/enriched dataset (joined with zone names)
- Build **Gold marts** for quick reporting (daily metrics, top zones, payment mix)
- Export small CSVs you can screenshot for a portfolio README

Data sources (official):
- TLC Trip Record Data page (monthly Parquet files)
- Taxi zone lookup table (CSV)

---

## 0) Prereqs

- **Python 3.10+**
- **Java 17+** (Temurin/OpenJDK recommended)
- macOS/Linux: works out of the box
- Windows: it works too, but make sure `JAVA_HOME` is set.

---

## 1) Setup

```bash
python -m venv .venv
# mac/linux
source .venv/bin/activate
# windows (powershell)
# .venv\Scripts\Activate.ps1

pip install -r requirements.txt
```

---

## 2) Download data (one month)

Pick a month like `2023-07` (change if you want).

### macOS/Linux
```bash
bash scripts/download_data.sh 2023-07
```

### Windows (PowerShell)
```powershell
powershell -ExecutionPolicy Bypass -File scripts\download_data.ps1 -Month 2023-07
```

This downloads:
- `data/raw/yellow_tripdata_2023-07.parquet`
- `data/raw/taxi_zone_lookup.csv`

---

## 3) Run ETL + analytics

```bash
python -m src.pipeline --month 2023-07
```

Outputs:
- `data/silver/yellow_trips/` (Parquet, partitioned by pickup_date)
- `data/gold/daily_metrics/` (Parquet)
- `data/gold/top_pickup_zones/` (Parquet)
- `outputs/daily_metrics.csv`
- `outputs/top_pickup_zones.csv`

---

## 4) Quick portfolio screenshots

After running, open:
- `outputs/daily_metrics.csv`
- `outputs/top_pickup_zones.csv`

Take 1–2 screenshots for your README.

---

## Project structure

```
nyc-taxi-spark-mini/
  data/
    raw/
    silver/
    gold/
  outputs/
  scripts/
  src/
    jobs/
  tests/
```

---

## Notes / tuning ideas (optional)

- Try changing `--month` to a larger month or multiple months.
- Increase parallelism: edit `src/spark_session.py` (`spark.sql.shuffle.partitions`)
- Add a “Bronx vs Manhattan” chart using the gold CSVs.

