CREATE TABLE IF NOT EXISTS covid_country_daily (
  country        VARCHAR(100) NOT NULL,
  report_date    DATE         NOT NULL,
  confirmed      BIGINT,
  recovered      BIGINT,
  deaths         BIGINT,
  active         BIGINT,
  mortality_rate DOUBLE PRECISION,
  recovery_rate  DOUBLE PRECISION,
  new_cases      BIGINT,
  new_deaths     BIGINT,
  processed_at   TIMESTAMP DEFAULT now(),
  PRIMARY KEY (country, report_date)
);

CREATE TABLE IF NOT EXISTS covid_stage (
  country        VARCHAR(100),
  report_date    DATE,
  confirmed      BIGINT,
  recovered      BIGINT,
  deaths         BIGINT,
  active         BIGINT,
  mortality_rate DOUBLE PRECISION,
  recovery_rate  DOUBLE PRECISION,
  new_cases      BIGINT,
  new_deaths     BIGINT,
  processed_at   TIMESTAMP DEFAULT now()
);

CREATE OR REPLACE FUNCTION upsert_covid() RETURNS trigger AS $$
BEGIN
  INSERT INTO covid_country_daily
    (country, report_date, confirmed, recovered, deaths, active,
     mortality_rate, recovery_rate, new_cases, new_deaths, processed_at)
  VALUES
    (NEW.country, NEW.report_date, NEW.confirmed, NEW.recovered, NEW.deaths, NEW.active,
     NEW.mortality_rate, NEW.recovery_rate, NEW.new_cases, NEW.new_deaths, NEW.processed_at)
  ON CONFLICT (country, report_date) DO UPDATE SET
    confirmed = EXCLUDED.confirmed, recovered = EXCLUDED.recovered,
    deaths = EXCLUDED.deaths, active = EXCLUDED.active,
    mortality_rate = EXCLUDED.mortality_rate, recovery_rate = EXCLUDED.recovery_rate,
    new_cases = EXCLUDED.new_cases, new_deaths = EXCLUDED.new_deaths,
    processed_at = EXCLUDED.processed_at;
  RETURN NEW;
END $$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_upsert ON covid_stage;
CREATE TRIGGER trg_upsert AFTER INSERT ON covid_stage
FOR EACH ROW EXECUTE FUNCTION upsert_covid();

-- ============================================================
-- Hotspot identification table (latest status per country)
-- ============================================================
CREATE TABLE IF NOT EXISTS covid_hotspots (
  country           VARCHAR(100) PRIMARY KEY,
  report_date       DATE         NOT NULL,
  confirmed         BIGINT,
  active            BIGINT,
  new_cases         BIGINT,
  avg_7d_new_cases  DOUBLE PRECISION,
  growth_vs_avg_pct DOUBLE PRECISION,
  hotspot_level     VARCHAR(20)  NOT NULL,
  is_hotspot        BOOLEAN      NOT NULL,
  updated_at        TIMESTAMP    DEFAULT now()
);

CREATE TABLE IF NOT EXISTS covid_hotspots_stage (
  country           VARCHAR(100),
  report_date       DATE,
  confirmed         BIGINT,
  active            BIGINT,
  new_cases         BIGINT,
  avg_7d_new_cases  DOUBLE PRECISION,
  growth_vs_avg_pct DOUBLE PRECISION,
  hotspot_level     VARCHAR(20),
  is_hotspot        BOOLEAN,
  updated_at        TIMESTAMP    DEFAULT now()
);

CREATE OR REPLACE FUNCTION upsert_covid_hotspots() RETURNS trigger AS $$
BEGIN
  INSERT INTO covid_hotspots
    (country, report_date, confirmed, active, new_cases,
     avg_7d_new_cases, growth_vs_avg_pct, hotspot_level, is_hotspot, updated_at)
  VALUES
    (NEW.country, NEW.report_date, NEW.confirmed, NEW.active, NEW.new_cases,
     NEW.avg_7d_new_cases, NEW.growth_vs_avg_pct, NEW.hotspot_level, NEW.is_hotspot,
     COALESCE(NEW.updated_at, now()))
  ON CONFLICT (country) DO UPDATE SET
    report_date       = EXCLUDED.report_date,
    confirmed         = EXCLUDED.confirmed,
    active            = EXCLUDED.active,
    new_cases         = EXCLUDED.new_cases,
    avg_7d_new_cases  = EXCLUDED.avg_7d_new_cases,
    growth_vs_avg_pct = EXCLUDED.growth_vs_avg_pct,
    hotspot_level     = EXCLUDED.hotspot_level,
    is_hotspot        = EXCLUDED.is_hotspot,
    updated_at        = EXCLUDED.updated_at;
  RETURN NEW;
END $$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_upsert_hotspots ON covid_hotspots_stage;
CREATE TRIGGER trg_upsert_hotspots AFTER INSERT ON covid_hotspots_stage
FOR EACH ROW EXECUTE FUNCTION upsert_covid_hotspots();

-- ============================================================
-- Future trend predictions table (+1, +3, +7 day horizons)
-- ============================================================
CREATE TABLE IF NOT EXISTS covid_predictions (
  country             VARCHAR(100) NOT NULL,
  horizon_days        INT          NOT NULL,
  base_date           DATE         NOT NULL,
  forecast_date       DATE         NOT NULL,
  current_confirmed   BIGINT,
  predicted_confirmed BIGINT,
  predicted_new_cases BIGINT,
  daily_trend_slope   DOUBLE PRECISION,
  r2_score            DOUBLE PRECISION,
  trend_direction     VARCHAR(20),
  updated_at          TIMESTAMP    DEFAULT now(),
  PRIMARY KEY (country, horizon_days)
);

CREATE TABLE IF NOT EXISTS covid_predictions_stage (
  country             VARCHAR(100),
  horizon_days        INT,
  base_date           DATE,
  forecast_date       DATE,
  current_confirmed   BIGINT,
  predicted_confirmed BIGINT,
  predicted_new_cases BIGINT,
  daily_trend_slope   DOUBLE PRECISION,
  r2_score            DOUBLE PRECISION,
  trend_direction     VARCHAR(20),
  updated_at          TIMESTAMP    DEFAULT now()
);

CREATE OR REPLACE FUNCTION upsert_covid_predictions() RETURNS trigger AS $$
BEGIN
  INSERT INTO covid_predictions
    (country, horizon_days, base_date, forecast_date, current_confirmed,
     predicted_confirmed, predicted_new_cases, daily_trend_slope, r2_score,
     trend_direction, updated_at)
  VALUES
    (NEW.country, NEW.horizon_days, NEW.base_date, NEW.forecast_date, NEW.current_confirmed,
     NEW.predicted_confirmed, NEW.predicted_new_cases, NEW.daily_trend_slope, NEW.r2_score,
     NEW.trend_direction, COALESCE(NEW.updated_at, now()))
  ON CONFLICT (country, horizon_days) DO UPDATE SET
    base_date           = EXCLUDED.base_date,
    forecast_date       = EXCLUDED.forecast_date,
    current_confirmed   = EXCLUDED.current_confirmed,
    predicted_confirmed = EXCLUDED.predicted_confirmed,
    predicted_new_cases = EXCLUDED.predicted_new_cases,
    daily_trend_slope   = EXCLUDED.daily_trend_slope,
    r2_score            = EXCLUDED.r2_score,
    trend_direction     = EXCLUDED.trend_direction,
    updated_at          = EXCLUDED.updated_at;
  RETURN NEW;
END $$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_upsert_predictions ON covid_predictions_stage;
CREATE TRIGGER trg_upsert_predictions AFTER INSERT ON covid_predictions_stage
FOR EACH ROW EXECUTE FUNCTION upsert_covid_predictions();
