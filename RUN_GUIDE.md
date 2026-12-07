# COVID-19 Real-Time Big Data Pipeline — Run Guide (WSL)

> **Prerequisite:** Make sure **Docker Desktop** is open and running on Windows with WSL 2 integration enabled before running these commands.

---

## 1. Start the Docker Stack (Terminal 1 — WSL)

```bash
cd ~/projects/covid19-big-data
docker compose up -d
docker compose ps
```

Wait until `covid-kafka` and `covid-postgres` both report `(healthy)`.

---

## 2. Initialize PostgreSQL Schema (First Run or After `down -v`)

```bash
cd ~/projects/covid19-big-data
docker compose exec -T postgres psql -U covid_user -d covid_db < schema.sql
```

Ensure Spark checkpoint directory permissions are set:

```bash
docker compose exec -u root spark chown -R spark:spark /tmp/spark-checkpoints
```

---

## 3. Verify / Start Apache NiFi Flow (Browser)

1. Open **https://localhost:8443/nifi** (wait ~30–45 seconds after `docker compose up -d`).
2. Accept the self-signed certificate warning (**Advanced → Proceed**).
3. Log in with:
   - **Username:** `admin`
   - **Password:** `CovidProjectLocal2026!`
4. Confirm the **COVID-19 ETL** process group is running (green play icons).
   - If importing fresh: drag a Process Group onto the canvas, upload `covid_nifi_flow.json.json`, enable all controller services, and start the group.

---

## 4. Start Spark Structured Streaming (Terminal 1 — WSL)

```bash
cd ~/projects/covid19-big-data
docker compose exec spark /opt/spark/bin/spark-submit \
  --master "local[*]" \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.postgresql:postgresql:42.7.4 \
  /opt/spark-apps/covid_job.py
```

- **Spark UI:** http://localhost:4040

*(Optional — to reprocess `covid_clean` from scratch, clear the Spark checkpoint before starting):*

```bash
docker compose exec -u root spark rm -rf /tmp/spark-checkpoints/covid
```

---

## 5. Start the Kafka Producer (Terminal 2 — WSL)

```bash
cd ~/projects/covid19-big-data
python3 producer.py
```

*(Install `kafka-python` once if needed: `pip install kafka-python`)*

---

## 6. Live Monitoring (Optional — Windows PowerShell)

```powershell
cd "e:\Sec3_Term 1\Big data\project"
powershell -ExecutionPolicy Bypass -File .\monitor.ps1
```

---

## 7. Verify Results in PostgreSQL (Terminal 3 — WSL)

*(Using `-P pager=off` prints results directly without opening the `(END)` pager; if a pager ever opens, press `q` to exit.)*

### Row counts across all 5 analytics tables
```bash
cd ~/projects/covid19-big-data
docker compose exec postgres psql -P pager=off -U covid_user -d covid_db -c "
SELECT 'covid_country_daily' AS tbl, count(*) AS rows, count(DISTINCT country) AS countries FROM covid_country_daily
UNION ALL SELECT 'covid_hotspots', count(*), count(DISTINCT country) FROM covid_hotspots
UNION ALL SELECT 'covid_predictions', count(*), count(DISTINCT country) FROM covid_predictions
UNION ALL SELECT 'covid_daily_summary', count(*), NULL FROM covid_daily_summary
UNION ALL SELECT 'covid_risk_counts', count(*), NULL FROM covid_risk_counts;"
```

### Daily global spread summary (latest 5 dates)
```bash
docker compose exec postgres psql -P pager=off -U covid_user -d covid_db -c "
SELECT * FROM covid_daily_summary ORDER BY report_date DESC LIMIT 5;"
```

### Active COVID-19 hotspots
```bash
docker compose exec postgres psql -P pager=off -U covid_user -d covid_db -c "
SELECT country, report_date, new_cases, avg_7d_new_cases, growth_vs_avg_pct, hotspot_level
FROM covid_hotspots
WHERE is_hotspot = true
ORDER BY new_cases DESC
LIMIT 10;"
```

### 7-day future trend predictions
```bash
docker compose exec postgres psql -P pager=off -U covid_user -d covid_db -c "
SELECT country, base_date, forecast_date, current_confirmed, predicted_confirmed, predicted_new_cases, r2_score, trend_direction
FROM covid_predictions
WHERE horizon_days = 7
ORDER BY predicted_new_cases DESC
LIMIT 10;"
```

### All forecast horizons (+1, +3, +7 days) for one country
```bash
docker compose exec postgres psql -P pager=off -U covid_user -d covid_db -c "
SELECT country, horizon_days, forecast_date, current_confirmed, predicted_confirmed, predicted_new_cases, r2_score, trend_direction
FROM covid_predictions
WHERE country = 'USA'
ORDER BY horizon_days;"
```

### Risk level counts (from Spark Core RDD `countByValue`)
```bash
docker compose exec postgres psql -P pager=off -U covid_user -d covid_db -c "
SELECT * FROM covid_risk_counts ORDER BY records DESC;"
```

---

## 8. Stop the Pipeline Safely (Without Losing Data)

1. Press `Ctrl+C` in the Spark terminal and Producer terminal.
2. Stop containers while preserving all PostgreSQL tables, Kafka topics, and the saved NiFi flow:

```bash
cd ~/projects/covid19-big-data
docker compose stop
```

> **Warning:** Do **not** run `docker compose down -v` unless you intentionally want to wipe all volumes, database tables, Kafka topics, and the saved NiFi flow.
