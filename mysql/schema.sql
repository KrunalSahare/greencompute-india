-- GreenCompute India - relational metadata, dimensions, daily/monthly summaries and application records.
-- MySQL 8.0+. The hourly history (millions of rows) deliberately lives in HDFS/Hive, NOT here:
-- energy_consumption / water_consumption / renewable_energy hold DAILY facility summaries.
-- Re-runnable: every statement is IF NOT EXISTS.

CREATE DATABASE IF NOT EXISTS greencompute_india CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
USE greencompute_india;

CREATE TABLE IF NOT EXISTS cooling_systems (
  cooling_type        VARCHAR(32)  NOT NULL,
  description         VARCHAR(255) NOT NULL,
  base_cooling_ratio  DECIMAL(6,4) NOT NULL,
  ref_temp_c          DECIMAL(5,2) NOT NULL,
  temp_coeff_per_c    DECIMAL(7,5) NOT NULL,
  humidity_coeff      DECIMAL(7,5) NOT NULL,
  water_l_per_it_kwh  DECIMAL(7,4) NOT NULL,
  data_source         VARCHAR(20)  NOT NULL,
  PRIMARY KEY (cooling_type),
  CONSTRAINT chk_cs_source CHECK (data_source IN ('measured','publicly_reported','estimated','simulated')),
  CONSTRAINT chk_cs_ratio CHECK (base_cooling_ratio >= 0 AND water_l_per_it_kwh >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS carbon_factors (
  geography           VARCHAR(64)  NOT NULL,
  year                SMALLINT     NOT NULL,
  ef_kgco2e_per_kwh   DECIMAL(8,5) NOT NULL,
  unit                VARCHAR(20)  NOT NULL,
  source              VARCHAR(512) NOT NULL,
  source_url          VARCHAR(255),
  data_class          VARCHAR(20)  NOT NULL,
  verified            VARCHAR(5)   NOT NULL,
  notes               VARCHAR(512),
  PRIMARY KEY (geography, year),
  CONSTRAINT chk_cf_class CHECK (data_class IN ('measured','publicly_reported','estimated','simulated')),
  CONSTRAINT chk_cf_value CHECK (ef_kgco2e_per_kwh >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS electricity_tariffs (
  state               VARCHAR(64)  NOT NULL,
  year                SMALLINT     NOT NULL,
  tariff_inr_per_kwh  DECIMAL(8,4) NOT NULL,
  data_source         VARCHAR(20)  NOT NULL,
  notes               VARCHAR(512),
  PRIMARY KEY (state, year),
  CONSTRAINT chk_et_value CHECK (tariff_inr_per_kwh > 0),
  CONSTRAINT chk_et_source CHECK (data_source IN ('measured','publicly_reported','estimated','simulated'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS data_centres (
  facility_id         VARCHAR(20)  NOT NULL,
  facility_name       VARCHAR(100) NOT NULL,
  city                VARCHAR(64)  NOT NULL,
  state               VARCHAR(64)  NOT NULL,
  latitude            DECIMAL(9,6),
  longitude           DECIMAL(9,6),
  tier                TINYINT,
  it_capacity_kw      DECIMAL(10,1) NOT NULL,
  cooling_type        VARCHAR(32)  NOT NULL,
  water_source        VARCHAR(32),
  commissioned_year   SMALLINT,
  data_source         VARCHAR(20)  NOT NULL,
  PRIMARY KEY (facility_id),
  CONSTRAINT fk_dc_cooling FOREIGN KEY (cooling_type) REFERENCES cooling_systems (cooling_type),
  CONSTRAINT chk_dc_tier CHECK (tier IS NULL OR tier BETWEEN 1 AND 4),
  CONSTRAINT chk_dc_capacity CHECK (it_capacity_kw > 0),
  CONSTRAINT chk_dc_source CHECK (data_source IN ('measured','publicly_reported','estimated','simulated')),
  INDEX idx_dc_city (city),
  INDEX idx_dc_state (state)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS energy_consumption (
  facility_id   VARCHAR(20)   NOT NULL,
  reading_date  DATE          NOT NULL,
  hours         TINYINT       NOT NULL,
  it_kwh        DECIMAL(14,3) NOT NULL,
  cooling_kwh   DECIMAL(14,3) NOT NULL,
  other_kwh     DECIMAL(14,3) NOT NULL,
  total_kwh     DECIMAL(14,3) NOT NULL,
  cost_inr      DECIMAL(16,2),
  co2e_kg       DECIMAL(16,3),
  PRIMARY KEY (facility_id, reading_date),
  CONSTRAINT fk_ec_dc FOREIGN KEY (facility_id) REFERENCES data_centres (facility_id) ON DELETE CASCADE,
  CONSTRAINT chk_ec_hours CHECK (hours BETWEEN 1 AND 24),
  CONSTRAINT chk_ec_nonneg CHECK (it_kwh >= 0 AND cooling_kwh >= 0 AND other_kwh >= 0 AND total_kwh >= 0),
  CONSTRAINT chk_ec_total CHECK (total_kwh >= it_kwh),
  INDEX idx_ec_date (reading_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS water_consumption (
  facility_id   VARCHAR(20)   NOT NULL,
  reading_date  DATE          NOT NULL,
  water_litres  DECIMAL(16,2) NOT NULL,
  wue           DECIMAL(10,4),
  PRIMARY KEY (facility_id, reading_date),
  CONSTRAINT fk_wc_dc FOREIGN KEY (facility_id) REFERENCES data_centres (facility_id) ON DELETE CASCADE,
  CONSTRAINT chk_wc_nonneg CHECK (water_litres >= 0),
  INDEX idx_wc_date (reading_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS renewable_energy (
  facility_id          VARCHAR(20)   NOT NULL,
  reading_date         DATE          NOT NULL,
  renewable_kwh        DECIMAL(14,3) NOT NULL,
  renewable_share_pct  DECIMAL(7,3),
  PRIMARY KEY (facility_id, reading_date),
  CONSTRAINT fk_re_dc FOREIGN KEY (facility_id) REFERENCES data_centres (facility_id) ON DELETE CASCADE,
  CONSTRAINT chk_re_range CHECK (renewable_kwh >= 0 AND (renewable_share_pct IS NULL OR renewable_share_pct BETWEEN 0 AND 100.001)),
  INDEX idx_re_date (reading_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS weather_data (
  city              VARCHAR(64)  NOT NULL,
  weather_date      DATE         NOT NULL,
  avg_temperature_c DECIMAL(6,2),
  min_temperature_c DECIMAL(6,2),
  max_temperature_c DECIMAL(6,2),
  avg_humidity_pct  DECIMAL(6,2),
  PRIMARY KEY (city, weather_date),
  CONSTRAINT chk_wd_hum CHECK (avg_humidity_pct IS NULL OR avg_humidity_pct BETWEEN 0 AND 100)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS sustainability_metrics (
  facility_id          VARCHAR(20)   NOT NULL,
  year                 SMALLINT      NOT NULL,
  month                TINYINT       NOT NULL,
  total_kwh            DECIMAL(16,3) NOT NULL,
  pue                  DECIMAL(8,4),
  wue                  DECIMAL(10,4),
  cue                  DECIMAL(10,5),
  cooling_share_pct    DECIMAL(7,3),
  renewable_share_pct  DECIMAL(7,3),
  completeness_pct     DECIMAL(7,3),
  PRIMARY KEY (facility_id, year, month),
  CONSTRAINT fk_sm_dc FOREIGN KEY (facility_id) REFERENCES data_centres (facility_id) ON DELETE CASCADE,
  CONSTRAINT chk_sm_month CHECK (month BETWEEN 1 AND 12),
  CONSTRAINT chk_sm_pue CHECK (pue IS NULL OR pue >= 1),
  INDEX idx_sm_ym (year, month)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS simulation_scenarios (
  scenario_id    BIGINT NOT NULL AUTO_INCREMENT,
  name           VARCHAR(120) NOT NULL,
  scope          VARCHAR(200),
  baseline_json  TEXT NOT NULL,
  proposal_json  TEXT NOT NULL,
  result_json    TEXT NOT NULL,
  created_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (scenario_id),
  INDEX idx_ss_created (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS pipeline_runs (
  run_id        BIGINT NOT NULL AUTO_INCREMENT,
  engine        VARCHAR(16)  NOT NULL,
  run_name      VARCHAR(64)  NOT NULL,
  rows_in       BIGINT,
  rows_out      BIGINT,
  quality       VARCHAR(16),
  finished_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (run_id),
  CONSTRAINT chk_pr_engine CHECK (engine IN ('pandas','spark'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
