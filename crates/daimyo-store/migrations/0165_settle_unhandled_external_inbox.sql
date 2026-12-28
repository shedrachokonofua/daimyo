-- Settle stranded host-synthesized external inbox items that no handler in
-- the machine's pinned definition matches, and clear external/closing left
-- pending on non-active (closed/draining/failed/completed) instances.
--
-- Trigger-subscribed external items (e.g. external/gitlab) are preserved
-- untouched for upgrade compatibility; the pump now paginates past parked
-- prefixes so they can never starve or livelock an instance.
--
-- Note: intentionally NOT named *_additive_* because it updates existing
-- rows rather than adding schema objects.
BEGIN;

UPDATE machine_inbox i
SET status = 'ignored',
    reason = 'no external handler in machine definition',
    settled_at = now()
FROM machine_instances m
WHERE i.instance_id = m.id
  AND i.status = 'pending'
  AND i.kind = 'external'
  AND (i.name = 'idle' OR i.name LIKE 'swarm.%')
  AND NOT EXISTS (
      SELECT 1
      FROM jsonb_each(
          CASE
              WHEN jsonb_typeof(m.def->'states') = 'object' THEN m.def->'states'
              ELSE '{}'::jsonb
          END
      ) AS st(state_name, state_def),
      jsonb_array_elements(
          CASE
              WHEN jsonb_typeof(st.state_def) = 'object'
                   AND jsonb_typeof(st.state_def->'on') = 'array'
              THEN st.state_def->'on'
              ELSE '[]'::jsonb
          END
      ) AS h(handler)
      WHERE h.handler->'event'->>'kind' = 'external'
        AND (
            h.handler->'event'->'name' IS NULL
            OR jsonb_typeof(h.handler->'event'->'name') = 'null'
            OR h.handler->'event'->>'name' = i.name
            OR (
                right(h.handler->'event'->>'name', 1) = '*'
                AND starts_with(
                    COALESCE(i.name, ''),
                    left(
                        h.handler->'event'->>'name',
                        length(h.handler->'event'->>'name') - 1
                    )
                )
            )
        )
  );

UPDATE machine_inbox i
SET status = 'rejected',
    reason = 'host closing',
    settled_at = now()
FROM machine_instances m
WHERE i.instance_id = m.id
  AND i.status = 'pending'
  AND i.kind = 'external'
  AND i.name = 'closing'
  AND m.status <> 'active';

COMMIT;
