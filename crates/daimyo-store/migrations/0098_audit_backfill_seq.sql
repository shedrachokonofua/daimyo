-- no-transaction
-- Backfill per-org `seq` on pre-existing already-hashed rows in their current
-- chain order (`id`), in committed batches per org.
--
-- Running outside an outer transaction (`-- no-transaction`) lets each batch of
-- 10,000 rows COMMIT independently: progress is durable and resumable on retry,
-- autovacuum can reclaim dead tuples between batches instead of doubling table
-- size, and WAL flushes steadily rather than in one multi-GB transaction.
-- `VALIDATE CONSTRAINT` runs separately in migration 0101.

DO $$
DECLARE
    v_batch_size CONSTANT integer := 10000;
    v_orgs text[];
    v_org text;
    v_first_seq bigint;
    v_last_seq bigint;
    v_last_id bigint;
    v_seq bigint;
    v_batch_max_id bigint;
    v_batch_count bigint;
BEGIN
    -- Loose index scan over `audit_org_id_idx` (org_id, id): O(#orgs * log N),
    -- avoiding a full-table scan even on multi-million-row tables.
    WITH RECURSIVE orgs AS (
        (SELECT org_id FROM audit ORDER BY org_id LIMIT 1)
        UNION ALL
        SELECT (
            SELECT a.org_id
            FROM audit a
            WHERE a.org_id > o.org_id
            ORDER BY a.org_id
            LIMIT 1
        )
        FROM orgs o
        WHERE o.org_id IS NOT NULL
    )
    SELECT COALESCE(array_agg(org_id ORDER BY org_id), '{}')
    INTO v_orgs
    FROM orgs
    WHERE org_id IS NOT NULL;

    COMMIT;

    FOREACH v_org IN ARRAY v_orgs LOOP
        -- Check the org's boundary rows via `audit_org_id_idx` so a fresh run
        -- starts at 0 in O(log N) and a resumed run skips completed orgs.
        SELECT seq INTO v_first_seq
        FROM audit
        WHERE org_id = v_org
        ORDER BY org_id ASC, id ASC
        LIMIT 1;

        IF v_first_seq IS NULL THEN
            v_last_id := 0;
            v_seq := 0;
        ELSE
            SELECT seq INTO v_last_seq
            FROM audit
            WHERE org_id = v_org
            ORDER BY org_id DESC, id DESC
            LIMIT 1;

            IF v_last_seq IS NOT NULL THEN
                CONTINUE;
            END IF;

            -- Resuming an interrupted backfill mid-org.
            SELECT COALESCE(max(id), 0), COALESCE(max(seq), 0)
            INTO v_last_id, v_seq
            FROM audit
            WHERE org_id = v_org AND seq IS NOT NULL;
        END IF;

        LOOP
            WITH batch AS (
                SELECT id,
                       v_seq + row_number() OVER (ORDER BY id) AS new_seq
                FROM audit
                WHERE org_id = v_org
                  AND id > v_last_id
                  AND seq IS NULL
                  AND hash <> ''
                ORDER BY org_id ASC, id ASC
                LIMIT v_batch_size
            ),
            updated AS (
                UPDATE audit a
                SET seq = b.new_seq
                FROM batch b
                WHERE a.id = b.id AND a.seq IS NULL
                RETURNING a.id
            )
            SELECT max(id), count(*)
            INTO v_batch_max_id, v_batch_count
            FROM updated;

            COMMIT;

            EXIT WHEN v_batch_count IS NULL OR v_batch_count = 0;

            v_last_id := v_batch_max_id;
            v_seq := v_seq + v_batch_count;

            EXIT WHEN v_batch_count < v_batch_size;
        END LOOP;
    END LOOP;
END;
$$;
