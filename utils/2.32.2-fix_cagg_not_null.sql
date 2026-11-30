-- Standalone repair for timescaledb issue #11020.
--
-- Continuous aggregate materialization hypertables have columns marked
-- NOT NULL in pg_attribute without a matching NOT NULL constraint in
-- pg_constraint. This adds the missing constraint, which also propagates
-- it to the chunks. The script runs one transaction per materialization
-- hypertable and it will take AccessExclusiveLock on materialization
-- hypertable and its chunks during the transaction.
--
-- The assumption is that NOT NULL columns are already NOT NULL in the chunks,
-- so the constraints are added as NOT VALID to avoid scanning the chunks. The
-- constraints are then marked as valid on the hypertable and its chunks.

DO $$
DECLARE
  lock_wait CONSTANT text := '5s';
  rec record;
  fixed int := 0;
  skipped int := 0;
BEGIN
  IF pg_catalog.current_setting('server_version_num')::int < 180000 THEN
    RAISE NOTICE 'PostgreSQL version is older than 18, nothing to do';
    RETURN;
  END IF;

  FOR rec IN
    SELECT a.attrelid::regclass AS mat_ht,
           pg_catalog.array_agg(a.attname ORDER BY a.attnum) AS cols
    FROM _timescaledb_catalog.continuous_agg ca
    JOIN _timescaledb_catalog.hypertable h ON h.id = ca.mat_hypertable_id
    JOIN pg_catalog.pg_attribute a
      ON a.attrelid = pg_catalog.format('%I.%I', h.schema_name, h.table_name)::regclass
    WHERE a.attnum > 0
      AND NOT a.attisdropped
      AND a.attnotnull
      AND NOT EXISTS (
        SELECT FROM pg_catalog.pg_constraint c
        WHERE c.conrelid = a.attrelid AND c.contype = 'n' AND c.conkey = ARRAY[a.attnum])
    GROUP BY a.attrelid
    ORDER BY a.attrelid
  LOOP
    BEGIN
      PERFORM pg_catalog.set_config('lock_timeout', lock_wait, true);
      -- ADD CONSTRAINT on materialization hypertables are blocked on
      -- timescaledb version 2.32.1 and older. Restoring mode disables
      -- its DDL hooks for this transaction only, like they are disabled
      -- while an extension update script runs.
      PERFORM pg_catalog.set_config('timescaledb.restoring', 'on', true);

      EXECUTE pg_catalog.format('ALTER TABLE %s %s', rec.mat_ht,
        (SELECT pg_catalog.string_agg(
                  pg_catalog.format('ADD NOT NULL %I NOT VALID', col), ', ')
         FROM pg_catalog.unnest(rec.cols) AS col));

      -- Mark them as valid on the hypertable and its chunks. Match by
      -- column name since attribute numbers can differ on chunks.
      UPDATE pg_catalog.pg_constraint c SET convalidated = true
      FROM pg_catalog.pg_attribute a
      WHERE c.contype = 'n'
        AND NOT c.convalidated
        AND a.attrelid = c.conrelid
        AND a.attnum = c.conkey[1]
        AND a.attname = ANY (rec.cols)
        AND (c.conrelid = rec.mat_ht OR c.conrelid IN (
          SELECT inhrelid FROM pg_catalog.pg_inherits WHERE inhparent = rec.mat_ht));

      fixed := fixed + 1;
    EXCEPTION
      WHEN lock_not_available THEN
        skipped := skipped + 1;
        RAISE WARNING 'skipped %: could not get locks within %', rec.mat_ht, lock_wait;
    END;

    COMMIT;
  END LOOP;

  RAISE NOTICE 'fixed % materialization hypertable(s), skipped %', fixed, skipped;
END
$$;
