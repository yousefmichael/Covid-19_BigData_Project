# COVID-19 Real-Time Big Data Pipeline — Full Documentation

## 1. Project Overview
This project implements **Project #2: Real-time COVID-19 Data Processing and Analysis** as an end-to-end streaming data engineering and analytics pipeline using **Docker Compose**, **Apache Kafka**, **Apache NiFi**, **Apache Spark Structured Streaming**, and **PostgreSQL**.

It ingests country-level COVID-19 records, cleans and validates them in real time, enriches them with calculated active cases, mortality/recovery rates, daily deltas, **hotspot classifications**, and **multi-horizon future trend predictions**, and stores the results in PostgreSQL.

### End-to-End Architecture

```text
┌───────────────────┐     localhost:29092      ┌──────────────────────┐
│ data/covid_19.csv │ ──► producer.py ───────► │ Kafka: covid_raw     │
│ (5,950 data rows) │     (5,875 country msgs) │ (3 partitions)       │
└───────────────────┘                          └──────────┬───────────┘
                                                          │ kafka:9092
                                                          ▼
                                               ┌──────────────────────┐
                                               │ Apache NiFi ETL      │
                                               │ 1. ConsumeKafka      │
                                               │ 2. Validate          │
                                               │ 3. Normalize         │
                                               │ 4. ComputeActive     │
                                               └──┬────────────────┬──┘
                                                  │                │
                              valid + active      ▼                ▼ invalid / null
                       ┌──────────────────────┐        ┌──────────────────────┐
                       │ Kafka: covid_clean   │        │ Kafka: covid_rejected│
                       └──────────┬───────────┘        └──────────────────────┘
                                  │ kafka:9092
                                  ▼
                       ┌───────────────────────────────────────────────────────┐
                       │ Apache Spark Structured Streaming (covid_job.py)      │
                       │ • Mortality & recovery rates                          │
                       │ • Daily new_cases / new_deaths (Window + lag)         │
                       │ • Hotspot detection (7-day rolling avg + spike %)     │
                       │ • Trend forecasting (14-day OLS regression: +1,+3,+7d)│
                       └──────────┬──────────────────┬──────────────────┬──────┘
                                  │ JDBC (truncate)  │                  │
                                  ▼                  ▼                  ▼
                       ┌──────────────────┐ ┌─────────────────┐ ┌────────────────────┐
                       │ covid_stage      │ │covid_hotspots_  │ │covid_predictions_  │
                       │  └─►trg_upsert   │ │stage            │ │stage               │
                       │     ▼            │ │  └─►trg_upsert  │ │  └─►trg_upsert     │
                       │covid_country_    │ │     ▼           │ │     ▼              │
                       │daily (4,425 rows)│ │covid_hotspots   │ │covid_predictions   │
                       └──────────────────┘ │(177 rows)       │ │(531 rows)          │
                                            └─────────────────┘ └────────────────────┘
```

---

## 2. Project Folder Structure

| Path | Purpose |
|---|---|
| `compose.yaml` | Defines the 4 Docker services (`kafka`, `nifi`, `spark`, `postgres`), ports, networks, healthchecks, and persistent volumes. |
| `data/covid_19.csv` | Source COVID-19 dataset (5,951 lines: 1 header + 5,950 records across `2024-06-06` to `2024-06-30`). |
| `producer.py` | Python Kafka producer that reads `data/covid_19.csv`, filters non-country summary rows, and streams JSON events to `covid_raw`. |
| `covid_nifi_flow.json.json` | Exported Apache NiFi flow (`COVID-19 ETL`) containing 6 processors and 4 controller services. |
| `spark/covid_job.py` | PySpark Structured Streaming job that reads `covid_clean`, computes analytics, hotspots, and predictions, and writes to PostgreSQL. |
| `schema.sql` | PostgreSQL DDL creating the target tables, staging tables, and `AFTER INSERT` upsert triggers. |
| `monitor.ps1` | Windows PowerShell live terminal monitor showing Kafka offsets, NiFi lag, and PostgreSQL updates every 3 seconds. |

---

## 3. Docker Infrastructure (`compose.yaml`)

All four services share a default Docker Compose bridge network where containers address each other by service name (`kafka`, `nifi`, `spark`, `postgres`), while host tools on WSL/Windows connect via published `localhost` ports.

| Service | Container Name | Image | Host Port(s) | Persistent Volume(s) |
|---|---|---|---|---|
| **Kafka** | `covid-kafka` | `apache/kafka:4.4.0` | `29092` | `kafka_data` |
| **NiFi** | `covid-nifi` | `apache/nifi:2.12.0` | `8443` (HTTPS UI) | `nifi_conf`, `nifi_database_repository`, `nifi_flowfile_repository`, `nifi_content_repository`, `nifi_provenance_repository` |
| **Spark** | `covid-spark` | `apache/spark:4.3.0-scala2.13-java17-python3-ubuntu` | `4040` (Spark UI), `8888` (WSL compose) | `spark_checkpoints` (plus bind mounts `./spark` and `./data`) |
| **PostgreSQL** | `covid-postgres` | `postgres:17.11` | `5432` | `postgres_data` |

### Key Configuration Details
- **Kafka Dual Listeners (KRaft mode, no ZooKeeper):**
  - `INTERNAL://kafka:9092` — used by NiFi and Spark inside Docker.
  - `EXTERNAL://localhost:29092` — used by `producer.py` running on the host (WSL or Windows).
  - `KAFKA_NUM_PARTITIONS: "3"`, `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"`.
- **NiFi Web Binding & Credentials:**
  - `NIFI_WEB_HTTPS_HOST: "0.0.0.0"` allows the Windows browser to reach `https://localhost:8443/nifi` through Docker port forwarding.
  - Default login: `admin` / `CovidProjectLocal2026!` (NiFi 2.12.0 requires passwords to be **at least 12 characters**).
- **Spark Idle Container:**
  - Runs `sleep infinity` so you can submit streaming jobs interactively with `docker compose exec spark /opt/spark/bin/spark-submit ...`.
  - `./data` is mounted read-only (`:ro`) at `/opt/project-data`; `./spark` is mounted at `/opt/spark-apps`.
- **PostgreSQL Credentials:**
  - Database: `covid_db` | User: `covid_user` | Password: `covid_dev_password`.

---

## 4. Pipeline Stages in Detail

### Stage 1: Data Ingestion (`data/covid_19.csv` → `producer.py` → `covid_raw`)
- **CSV Schema:** `country,continent,population,day,time,Cases,Recovered,Deaths,Tests`
- **Filtering (`is_real_country`):** Skips rows where `continent` is blank or `country == "All"` (75 aggregate/continent rows skipped; **5,875** country rows sent).
- **Serialization:**
  - **Key:** `country` (UTF-8 string) — Kafka hashes the key so all dates for the same country land in the same partition in chronological order.
  - **Value:** JSON object:
    ```json
    {"date": "2024-06-30", "country": "USA", "confirmed": 111820082, "deaths": 1219487, "recovered": 109814428}
    ```
  - Non-numeric or missing numeric fields convert to `None` (`null` in JSON) when `MISSING_AS_ZERO = False`.
- **Rate Limiting:** `DELAY_SECONDS = 0.05` (~20 messages/sec, ~5 minutes for a full CSV pass).

---

### Stage 2: Real-Time ETL (`Apache NiFi — COVID-19 ETL`)
The NiFi process group `COVID-19 ETL` connects 6 processors using 4 controller services (`Kafka3ConnectionService`, `JsonTreeReader`, `JsonRecordSetWriter`, `JsonWriter-Active`):

1. **`ConsumeKafka`**
   - Subscribes to `covid_raw` with consumer group `nifi-covid-etl` (`auto.offset.reset = earliest`).
2. **`Validate` (`ValidateRecord`)**
   - Uses `JsonTreeReader` with an explicit Avro-style record schema (`date: string`, `country: string`, `confirmed: long`, `deaths: long`, `recovered: long`) and strict type checking.
3. **`Normalize` (`UpdateRecord`)**
   - Trims leading/trailing whitespace on `/country` using NiFi Expression Language: `${field.value:trim()}`.
4. **`ComputeActive` (`QueryRecord`)**
   - Runs Apache Calcite SQL over each FlowFile:
     - **`cleaned` relationship:**
       ```sql
       SELECT "date", country, confirmed, deaths, recovered,
              confirmed - deaths - recovered AS active
       FROM FLOWFILE
       WHERE confirmed >= 0 AND deaths >= 0 AND recovered >= 0
         AND deaths <= confirmed AND recovered <= confirmed
       ```
     - **`rejected_rows` relationship:**
       ```sql
       SELECT * FROM FLOWFILE
       WHERE NOT (confirmed >= 0 AND deaths >= 0 AND recovered >= 0
                  AND deaths <= confirmed AND recovered <= confirmed)
       ```
   - **Important behavior:** Rows with `NULL` in `deaths` or `recovered` (e.g., countries with missing recovery data in `covid_19.csv`) evaluate `recovered >= 0` as false/unknown and are routed to `covid_rejected`, leaving **177** complete countries (`177 × 25 days = 4,425` rows) in `covid_clean`. Because `Include Zero Record FlowFiles` is `true`, empty `[]` FlowFiles are also emitted on `rejected_rows`.
5. **`Publish Clean` (`PublishKafka`)**
   - Publishes JSON arrays (configured via `Output Grouping: output-array` on `JsonWriter-Active`) to Kafka topic `covid_clean` with `acks = all` and transactions enabled.
6. **`Publish Rejected` (`PublishKafka`)**
   - Publishes rejected records to Kafka topic `covid_rejected`.

---

### Stage 3: Stream Processing & Analytics (`spark/covid_job.py`)
The PySpark Structured Streaming job reads `covid_clean` from `kafka:9092` (`startingOffsets = earliest`) and tracks progress in `/tmp/spark-checkpoints/covid`.

1. **Parsing & Cleansing:**
   - Casts `value` to string, parses the JSON array with `from_json`, and uses `explode` to turn each array element into a row.
   - Filters out null `country`/`confirmed` and excludes aggregate names (`All`, `Africa`, `Asia`, `Europe`, `North-America`, `South-America`, `Oceania`).
   - Parses `date` into `report_date` (`DATE`).
2. **Rate Metrics:**
   - `mortality_rate = round((deaths / confirmed) * 100, 2)` (when `confirmed > 0`)
   - `recovery_rate = round((recovered / confirmed) * 100, 2)` (when `confirmed > 0`)
3. **Stateful Micro-Batch Processing (`foreachBatch` → `write_batch`):**
   - Deduplicates `(country, report_date)` within the micro-batch.
   - Reads existing history from PostgreSQL `covid_country_daily` for the countries present in the micro-batch, removes keys currently being re-sent (`left_anti` join) so a day is never compared with itself, and unions with the incoming batch.
   - Uses `Window.partitionBy("country").orderBy("report_date")` with `lag()` to compute:
     - `new_cases = confirmed - lag(confirmed)`
     - `new_deaths = deaths - lag(deaths)`
     - `avg_7d_new_cases = round(avg(new_cases) over rowsBetween(-6, 0), 2)`
4. **Hotspot Identification (`build_hotspots`):**
   - Selects the latest `report_date` per country and calculates `growth_vs_avg_pct = round((new_cases - avg_7d_new_cases) / avg_7d_new_cases * 100, 2)`.
   - Assigns `hotspot_level`:
     - **`CRITICAL`**: `new_cases >= 10000` OR (`new_cases >= 2000` AND `new_cases >= avg_7d_new_cases * 1.5`)
     - **`HIGH`**: `new_cases >= 3000` OR (`new_cases >= 500` AND `new_cases >= avg_7d_new_cases * 1.25`)
     - **`MODERATE`**: `new_cases >= 500` OR `active >= 50000`
     - **`LOW`**: otherwise
   - Sets `is_hotspot = hotspot_level IN ('CRITICAL', 'HIGH')`.
5. **Future Trend Prediction (`build_predictions`):**
   - Takes up to the **last 14 days** per country and indexes days (`day_idx = 0, 1, ..., N-1`).
   - Fits an OLS linear regression per country using Spark's built-in `regr_slope(confirmed, day_idx)` and `regr_r2(confirmed, day_idx)`.
   - Determines `trend_direction` by comparing the last 7-day average of `new_cases` (`avg_last_7d`) against the prior 7-day average (`avg_prev_7d`):
     - `INCREASING` (`> +10%`), `DECREASING` (`< -10%`), or `STABLE`.
   - Expands horizons **`+1`**, **`+3`**, and **`+7` days** (`forecast_date = base_date + horizon_days`), computing `predicted_new_cases = max(0, round(daily_trend_slope * horizon_days))` and `predicted_confirmed = current_confirmed + predicted_new_cases`.

---

### Stage 4: Database Storage & Upsert Pattern (`schema.sql`)
Spark cannot perform native PostgreSQL `ON CONFLICT` upserts through standard `.write.jdbc(...)`. To solve this cleanly without dropping table constraints, the database uses a **staging table + `AFTER INSERT` trigger** pattern for all three tables:

1. Spark writes each micro-batch using `.mode("overwrite").option("truncate", "true").jdbc(...)` into a `*_stage` table (`truncate=true` clears old staging rows without dropping the table or its trigger).
2. PostgreSQL fires an `AFTER INSERT FOR EACH ROW` trigger that executes `INSERT INTO <target_table> ... ON CONFLICT (...) DO UPDATE SET ...`.

| Target Table | Primary Key | Staging Table | Trigger | Typical Row Count |
|---|---|---|---|---|
| `covid_country_daily` | `(country, report_date)` | `covid_stage` | `trg_upsert` | `4,425` (177 countries × 25 days) |
| `covid_hotspots` | `(country)` | `covid_hotspots_stage` | `trg_upsert_hotspots` | `177` (latest status per country) |
| `covid_predictions` | `(country, horizon_days)` | `covid_predictions_stage` | `trg_upsert_predictions` | `531` (177 countries × 3 horizons) |

---

## 5. How to Run the Pipeline (WSL Ubuntu)

### Prerequisites
- **Docker Desktop** running on Windows with **WSL 2 integration** enabled for Ubuntu.
- Python 3 in WSL with `kafka-python` installed (`pip install kafka-python`).

### Step 1: Start Docker Services
```bash
cd ~/projects/covid19-big-data
docker compose up -d
docker compose ps
```
Wait until `covid-kafka` and `covid-postgres` report `(healthy)`.

### Step 2: Initialize Schema (First Run or After `down -v`)
```bash
docker compose exec -T postgres psql -U covid_user -d covid_db < schema.sql
```

### Step 3: Verify / Start NiFi Flow
1. Open **https://localhost:8443/nifi** in your browser (wait ~30–45 seconds after `docker compose up -d`).
2. Accept the self-signed certificate warning (**Advanced → Proceed to localhost**).
3. Log in with `admin` / `CovidProjectLocal2026!`.
4. Confirm the **COVID-19 ETL** process group is running (if importing fresh, drag a Process Group onto the canvas, upload `covid_nifi_flow.json.json`, enable its controller services, and start it).

### Step 4: Start Spark Structured Streaming (Terminal 1)
```bash
cd ~/projects/covid19-big-data
docker compose exec spark /opt/spark/bin/spark-submit \
  --master "local[*]" \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.postgresql:postgresql:42.7.4 \
  /opt/spark-apps/covid_job.py
```
- While running, the **Spark UI** is at **http://localhost:4040**.

### Step 5: Start the Kafka Producer (Terminal 2)
```bash
cd ~/projects/covid19-big-data
python3 producer.py
```

### Stopping Without Losing Data
```bash
cd ~/projects/covid19-big-data
docker compose stop        # pauses containers (or `docker compose down` to remove containers)
```
> **Warning:** Never run `docker compose down -v` unless you intend to wipe all PostgreSQL tables, Kafka topics, Spark checkpoints, and the saved NiFi flow.

---

## 6. Verification & Demo SQL Queries

```bash
# 1. Pipeline overview & latest write timestamp (UTC)
docker compose exec postgres psql -U covid_user -d covid_db -c "
SELECT count(*) AS total_rows,
       count(DISTINCT country) AS countries,
       min(report_date) AS first_date,
       max(report_date) AS last_date,
       max(processed_at) AS last_write
FROM covid_country_daily;"

# 2. Active COVID-19 hotspots
docker compose exec postgres psql -U covid_user -d covid_db -c "
SELECT country, report_date, new_cases, avg_7d_new_cases, growth_vs_avg_pct, hotspot_level
FROM covid_hotspots
WHERE is_hotspot = true
ORDER BY new_cases DESC
LIMIT 15;"

# 3. 7-day future predictions
docker compose exec postgres psql -U covid_user -d covid_db -c "
SELECT country, base_date, forecast_date, current_confirmed, predicted_confirmed, predicted_new_cases, r2_score, trend_direction
FROM covid_predictions
WHERE horizon_days = 7
ORDER BY predicted_new_cases DESC
LIMIT 15;"

# 4. All forecast horizons (+1, +3, +7 days) for one country
docker compose exec postgres psql -U covid_user -d covid_db -c "
SELECT country, horizon_days, forecast_date, current_confirmed, predicted_confirmed, predicted_new_cases, r2_score, trend_direction
FROM covid_predictions
WHERE country = 'USA'
ORDER BY horizon_days;"
```

### Live Monitoring (Windows PowerShell)
From `e:\Sec3_Term 1\Big data\project`:
```powershell
powershell -ExecutionPolicy Bypass -File .\monitor.ps1
```

---

## 7. Troubleshooting Reference

| Issue | Cause | Fix |
|---|---|---|
| **NiFi unreachable on `https://localhost:8443/nifi`** | `NIFI_WEB_HTTPS_HOST` set to `localhost` in `compose.yaml`, binding only inside the container. | Set `NIFI_WEB_HTTPS_HOST: "0.0.0.0"` and recreate NiFi (`docker compose up -d nifi`). |
| **NiFi rejects password change** | NiFi 2.12.0 enforces a 12-character minimum password length. | Use a password with at least 12 characters. |
| **Spark checkpoint `Permission denied`** | `/tmp/spark-checkpoints` volume owned by `root` while Spark runs as UID `185` (`spark`). | `docker compose exec -u root spark chown -R spark:spark /tmp/spark-checkpoints`. |
| **PostgreSQL `count(*)` stays at `4425` during re-runs** | `ON CONFLICT DO UPDATE` upserts over existing `(country, report_date)` rows. | Check `max(processed_at)` to see live updates, or run `TRUNCATE covid_country_daily;` before `producer.py` to watch rows climb from `0`. |
| **Spark `PG_PASSWORD` KeyError** | `PG_PASSWORD` env var not passed to `spark-submit`. | Ensure `PG_PASSWORD: "covid_dev_password"` is in `compose.yaml` (WSL) or pass `-e PG_PASSWORD=covid_dev_password` to `docker compose exec`. |
