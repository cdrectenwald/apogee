SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.exec.source.idle-timeout' = '30 s';
SET 'table.dml-sync' = 'false';

CREATE TABLE request_events (
  request_id STRING,
  trace_id STRING,
  tenant_id STRING,
  event_ts TIMESTAMP_LTZ(3),
  ingest_ts TIMESTAMP_LTZ(3),
  model_name STRING,
  prompt_version STRING,
  input_tokens BIGINT,
  output_tokens BIGINT,
  latency_ms DOUBLE,
  cost_usd DOUBLE,
  quality_score DOUBLE,
  groundedness_score DOUBLE,
  status_code INT,
  proc_time AS PROCTIME(),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '2' MINUTE
) WITH (
  'connector' = 'kafka',
  'topic' = 'llm.request.v1',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'properties.group.id' = 'apogee-flink-v1',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.fail-on-missing-field' = 'false',
  'json.ignore-parse-errors' = 'true'
);

CREATE CATALOG lakehouse WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://iceberg-rest:8181',
  'warehouse' = 's3://warehouse/',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://minio:9000',
  's3.path-style-access' = 'true',
  's3.access-key-id' = 'admin',
  's3.secret-access-key' = 'password123'
);

CREATE DATABASE IF NOT EXISTS lakehouse.apogee;

DROP TABLE IF EXISTS lakehouse.apogee.model_metrics_5m;
DROP TABLE IF EXISTS lakehouse.apogee.llm_requests;

CREATE TABLE IF NOT EXISTS lakehouse.apogee.llm_requests (
  request_id STRING NOT NULL,
  trace_id STRING,
  tenant_id STRING,
  event_ts TIMESTAMP_LTZ(3),
  ingest_ts TIMESTAMP_LTZ(3),
  model_name STRING NOT NULL,
  prompt_version STRING NOT NULL,
  input_tokens BIGINT,
  output_tokens BIGINT,
  latency_ms DOUBLE,
  cost_usd DOUBLE,
  quality_score DOUBLE,
  groundedness_score DOUBLE,
  status_code INT,
  event_date DATE,
  PRIMARY KEY (request_id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.format.default' = 'parquet'
);

CREATE TABLE IF NOT EXISTS lakehouse.apogee.model_metrics_5m (
  window_start TIMESTAMP_LTZ(3) NOT NULL,
  window_end TIMESTAMP_LTZ(3),
  model_name STRING NOT NULL,
  prompt_version STRING NOT NULL,
  requests BIGINT,
  avg_latency_ms DOUBLE,
  max_latency_ms DOUBLE,
  avg_output_tokens DOUBLE,
  total_cost_usd DOUBLE,
  cost_per_request DOUBLE,
  avg_quality DOUBLE,
  avg_groundedness DOUBLE,
  error_rate DOUBLE,
  PRIMARY KEY (window_start, model_name, prompt_version) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.format.default' = 'parquet'
);

CREATE TEMPORARY VIEW deduplicated_requests AS
SELECT request_id, trace_id, tenant_id, event_ts, ingest_ts, model_name,
       prompt_version, input_tokens, output_tokens, latency_ms, cost_usd,
       quality_score, groundedness_score, status_code
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY request_id ORDER BY proc_time) AS row_num
  FROM request_events
  WHERE request_id IS NOT NULL AND model_name IS NOT NULL
)
WHERE row_num = 1;

BEGIN STATEMENT SET;

INSERT INTO lakehouse.apogee.llm_requests
SELECT request_id, trace_id, tenant_id, event_ts, ingest_ts, model_name,
       prompt_version, input_tokens, output_tokens, latency_ms, cost_usd,
       quality_score, groundedness_score, status_code, CAST(event_ts AS DATE)
FROM deduplicated_requests;

INSERT INTO lakehouse.apogee.model_metrics_5m
SELECT window_start, window_end, model_name, prompt_version, COUNT(*),
       AVG(latency_ms), MAX(latency_ms),
       AVG(CAST(output_tokens AS DOUBLE)), SUM(cost_usd), AVG(cost_usd),
       AVG(quality_score), AVG(groundedness_score),
       SUM(CASE WHEN status_code >= 500 THEN 1 ELSE 0 END) * 1.0 / COUNT(*)
FROM TABLE(
  TUMBLE(TABLE deduplicated_requests, DESCRIPTOR(event_ts), INTERVAL '5' MINUTE)
)
GROUP BY window_start, window_end, model_name, prompt_version;

END;
