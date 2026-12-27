-- Data-quality checks: the dq_checks task of the medallion Job (DD-19).
--
-- Runs on a SQL warehouse after gold_transform succeeded. Every check counts the rows that break one rule
-- and writes one result row to ops.dq_check_results. 0 failing rows = passed.
-- The last statement fails the task (red run, failure e-mail) if any check of this run failed.
-- Results are written first, so the history is complete even for a failed run.
--
-- Parameters (named markers, set in resources/sports_odds.job.yml):
--   :catalog        e.g. sports_odds_dev
--   :run_id         the Job run, e.g. 839201746512
--   :force_failure  'true' adds one check that always fails, to test the alert; normally 'false'
--
-- Lineage joins compare kafka_cluster with <=> (null-safe equal): the Confluent records of Phase 3 have a NULL
-- cluster, and NULL = NULL is not true in SQL (DD-17).

USE CATALOG IDENTIFIER(:catalog);

CREATE TABLE IF NOT EXISTS ops.dq_check_results (
  run_id       STRING    COMMENT 'Job run that ran the checks.',
  check_name   STRING    COMMENT 'Name of the check, e.g. gold_fixture_no_regression.',
  layer        STRING    COMMENT 'Layer the check protects: silver, gold or test.',
  failing_rows BIGINT    COMMENT 'Rows that break the rule; 0 means passed.',
  passed       BOOLEAN   COMMENT 'true when failing_rows = 0.',
  checked_at   TIMESTAMP COMMENT 'When the check ran.'
)
COMMENT 'One row per data-quality check per Job run (DD-19).';

-- A repaired run keeps its run_id: replace that run's earlier results instead of adding to them.
DELETE FROM ops.dq_check_results WHERE run_id = :run_id;


-- ---------------------------------------------------------------------------------------------------------------
-- Silver
-- ---------------------------------------------------------------------------------------------------------------

-- 1. Every Bronze record is routed to exactly one place (DD-04): a Silver event table, quarantine, or removed as
--    a duplicate of an event that IS in Silver. Fails on a record that is lost, or that is in Silver AND quarantine.
INSERT INTO ops.dq_check_results (run_id, check_name, layer, failing_rows, passed, checked_at)
SELECT :run_id, 'silver_every_record_routed', 'silver', COUNT(*), COUNT(*) = 0, current_timestamp()
FROM (
  WITH valid_positions AS (
    SELECT source_cluster AS kafka_cluster, source_topic AS kafka_topic, source_partition AS kafka_partition,
           source_offset AS kafka_offset, event_id
    FROM silver.livegame_events
    UNION ALL
    SELECT source_cluster, source_topic, source_partition, source_offset, event_id
    FROM silver.liveodds_events
  ),
  lost_records AS (
    SELECT b.kafka_offset
    FROM bronze.sports_events AS b
    WHERE NOT EXISTS (
            SELECT 1 FROM valid_positions AS v
            WHERE v.kafka_cluster <=> b.kafka_cluster AND v.kafka_topic = b.kafka_topic
              AND v.kafka_partition = b.kafka_partition AND v.kafka_offset = b.kafka_offset)
      AND NOT EXISTS (
            SELECT 1 FROM silver.sports_events_quarantine AS q
            WHERE q.kafka_cluster <=> b.kafka_cluster AND q.kafka_topic = b.kafka_topic
              AND q.kafka_partition = b.kafka_partition AND q.kafka_offset = b.kafka_offset)
      AND NOT EXISTS (
            SELECT 1 FROM valid_positions AS v
            WHERE v.event_id = b.event_id)
  ),
  routed_twice AS (
    SELECT v.kafka_offset
    FROM valid_positions AS v
    JOIN silver.sports_events_quarantine AS q
      ON q.kafka_cluster <=> v.kafka_cluster AND q.kafka_topic = v.kafka_topic
     AND q.kafka_partition = v.kafka_partition AND q.kafka_offset = v.kafka_offset
  )
  SELECT kafka_offset FROM lost_records
  UNION ALL
  SELECT kafka_offset FROM routed_twice
);

-- 2. No event_id appears twice in Silver, across both event tables (DD-06).
INSERT INTO ops.dq_check_results (run_id, check_name, layer, failing_rows, passed, checked_at)
SELECT :run_id, 'silver_unique_event_id', 'silver', COUNT(*), COUNT(*) = 0, current_timestamp()
FROM (
  SELECT event_id
  FROM (
    SELECT event_id FROM silver.livegame_events
    UNION ALL
    SELECT event_id FROM silver.liveodds_events
  )
  GROUP BY event_id
  HAVING COUNT(*) > 1
);

-- 3. Every record with an injected invalid fault is in quarantine with the expected reason (DD-05).
--    The mapping is PRODUCER_FAULT_REASONS in src/lakehouse/rules.py. synthetic_fault can list several faults
--    (e.g. 'late,invalid_json'), so membership is tested with array_contains, not '='.
INSERT INTO ops.dq_check_results (run_id, check_name, layer, failing_rows, passed, checked_at)
SELECT :run_id, 'silver_fault_reason_mapping', 'silver', COUNT(*), COUNT(*) = 0, current_timestamp()
FROM (
  WITH fault_reasons AS (
    SELECT * FROM VALUES
      ('invalid_json',         'invalid_json'),
      ('missing_fixture_id',   'missing_fixture_id'),
      ('wrong_schema_version', 'unsupported_schema_version'),
      ('negative_clock',       'negative_clock'),
      ('unknown_status',       'invalid_status'),
      ('non_positive_price',   'invalid_price')
      AS fault_reasons(fault, reason)
  )
  SELECT b.kafka_offset
  FROM bronze.sports_events AS b
  JOIN fault_reasons AS f
    ON array_contains(split(b.synthetic_fault, ','), f.fault)
  WHERE NOT EXISTS (
          SELECT 1 FROM silver.sports_events_quarantine AS q
          WHERE q.kafka_cluster <=> b.kafka_cluster AND q.kafka_topic = b.kafka_topic
            AND q.kafka_partition = b.kafka_partition AND q.kafka_offset = b.kafka_offset
            AND array_contains(q.quarantine_reasons, f.reason))
);


-- ---------------------------------------------------------------------------------------------------------------
-- Gold (match tables cover fixtures in Gold scope only, DD-18)
-- ---------------------------------------------------------------------------------------------------------------

-- 4. Every current fixture row is the highest-sequence Silver event of its fixture (DD-07): no regression,
--    no missing and no extra fixtures.
INSERT INTO ops.dq_check_results (run_id, check_name, layer, failing_rows, passed, checked_at)
SELECT :run_id, 'gold_fixture_no_regression', 'gold', COUNT(*), COUNT(*) = 0, current_timestamp()
FROM (
  WITH best AS (
    SELECT fixture_id,
           max_by(event_id, struct(producer_sequence, provider_event_time, source_offset)) AS best_event_id
    FROM silver.livegame_events
    WHERE fixture_id LIKE 'fx-%'
    GROUP BY fixture_id
  )
  SELECT b.fixture_id
  FROM best AS b
  FULL OUTER JOIN gold.live_fixture_current AS c
    ON b.fixture_id = c.fixture_id
  WHERE NOT (b.best_event_id <=> c.source_event_id)
);

-- 5. The same for every odds selection.
INSERT INTO ops.dq_check_results (run_id, check_name, layer, failing_rows, passed, checked_at)
SELECT :run_id, 'gold_odds_no_regression', 'gold', COUNT(*), COUNT(*) = 0, current_timestamp()
FROM (
  WITH best AS (
    SELECT fixture_id, market_id, selection_id,
           max_by(event_id, struct(producer_sequence, provider_event_time, source_offset)) AS best_event_id
    FROM silver.liveodds_events
    WHERE fixture_id LIKE 'fx-%'
    GROUP BY fixture_id, market_id, selection_id
  )
  SELECT b.selection_id
  FROM best AS b
  FULL OUTER JOIN gold.live_odds_current AS c
    ON b.fixture_id = c.fixture_id AND b.market_id = c.market_id AND b.selection_id = c.selection_id
  WHERE NOT (b.best_event_id <=> c.source_event_id)
);

-- 6. History: exactly one open version per fixture, and it equals the current row.
INSERT INTO ops.dq_check_results (run_id, check_name, layer, failing_rows, passed, checked_at)
SELECT :run_id, 'gold_history_open_version', 'gold', COUNT(*), COUNT(*) = 0, current_timestamp()
FROM (
  WITH open_versions AS (
    SELECT * FROM gold.live_fixture_history WHERE __END_AT IS NULL
  ),
  open_version_count AS (
    SELECT fixture_id FROM open_versions GROUP BY fixture_id HAVING COUNT(*) > 1
  ),
  different_from_current AS (
    SELECT coalesce(h.fixture_id, c.fixture_id) AS fixture_id
    FROM open_versions AS h
    FULL OUTER JOIN gold.live_fixture_current AS c
      ON h.fixture_id = c.fixture_id
    WHERE NOT (h.status <=> c.status AND h.period <=> c.period AND h.clock_seconds <=> c.clock_seconds
               AND h.home_score <=> c.home_score AND h.away_score <=> c.away_score
               AND h.producer_sequence <=> c.producer_sequence)
  )
  SELECT fixture_id FROM open_version_count
  UNION ALL
  SELECT fixture_id FROM different_from_current
);

-- 7. History: no gaps and no overlaps. Each version ends exactly where the next one starts.
INSERT INTO ops.dq_check_results (run_id, check_name, layer, failing_rows, passed, checked_at)
SELECT :run_id, 'gold_history_no_gaps', 'gold', COUNT(*), COUNT(*) = 0, current_timestamp()
FROM (
  SELECT fixture_id, __END_AT,
         lead(__START_AT) OVER (PARTITION BY fixture_id ORDER BY __START_AT) AS next_start
  FROM gold.live_fixture_history
)
WHERE NOT (__END_AT <=> next_start);

-- 8. Feed health: every window reconciles, input = valid + duplicates + quarantined (DD-12).
INSERT INTO ops.dq_check_results (run_id, check_name, layer, failing_rows, passed, checked_at)
SELECT :run_id, 'gold_quality_window_reconciles', 'gold', COUNT(*), COUNT(*) = 0, current_timestamp()
FROM gold.pipeline_quality_metrics
WHERE input_events <> valid_events + duplicate_events + quarantined_events;

-- 9. Partition progress: Bronze holds every offset from 0 to the latest one, with no gap (DD-13).
INSERT INTO ops.dq_check_results (run_id, check_name, layer, failing_rows, passed, checked_at)
SELECT :run_id, 'gold_partition_progress_complete', 'gold', COUNT(*), COUNT(*) = 0, current_timestamp()
FROM gold.kafka_partition_progress
WHERE records_ingested <> latest_offset + 1;


-- ---------------------------------------------------------------------------------------------------------------
-- Alert test: only when the Job parameter dq_force_failure is 'true'
-- ---------------------------------------------------------------------------------------------------------------

-- 10. Always fails, to test the red run and the failure e-mail. Writes nothing when the switch is off.
INSERT INTO ops.dq_check_results (run_id, check_name, layer, failing_rows, passed, checked_at)
SELECT :run_id, 'dq_force_failure', 'test', 1, false, current_timestamp()
WHERE :force_failure = 'true';


-- ---------------------------------------------------------------------------------------------------------------
-- Verdict: fail the task if any check of this run failed
-- ---------------------------------------------------------------------------------------------------------------

-- Example message: "DQ checks failed for run 839201746512: gold_fixture_no_regression, dq_force_failure"
SELECT
  CASE
    WHEN COUNT(*) > 0 THEN raise_error(
      concat('DQ checks failed for run ', :run_id, ': ', array_join(collect_list(check_name), ', ')))
  END AS dq_verdict
FROM ops.dq_check_results
WHERE run_id = :run_id AND NOT passed;
