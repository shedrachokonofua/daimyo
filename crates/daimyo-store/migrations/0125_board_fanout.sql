-- Board fan-out and group barriers (INV-BOARD-10, INV-BOARD-11).
-- `item_key` names an item uniquely in its swarm, so a repeated fan-out
-- creates nothing twice; `item_group` gathers items behind one barrier.
ALTER TABLE board_items
    ADD COLUMN item_key text CHECK (item_key ~ '^[A-Za-z0-9_.:-]{1,128}$'),
    ADD COLUMN item_group text CHECK (item_group ~ '^[A-Za-z0-9_.:-]{1,128}$');
CREATE UNIQUE INDEX board_item_key ON board_items (swarm_id, item_key) WHERE item_key IS NOT NULL;
CREATE INDEX board_item_group ON board_items (swarm_id, item_group) WHERE item_group IS NOT NULL;
CREATE OR REPLACE VIEW swarm_items WITH (security_invoker=true) AS SELECT * FROM board_items;

-- When a grouped item settles, the group's barrier is checked at commit
-- (a deferred trigger, so the settlement's own swarm events are in the
-- inbox first). The swarm machine's row is locked before the group is
-- read: two transactions settling a group's last two items then see each
-- other's settlement in turn, and one of them announces it (the
-- `groups` model). The rule is `daimyo_kernel::fanout::group_outcome`:
-- every item done, or the first failure or cancellation. The dedupe key
-- announces each group once per machine.
CREATE FUNCTION board_group_settle() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  inst text;
  total int; done int; failed int; canceled int;
  outcome text;
  dedupe text := 'board-group:' || NEW.item_group;
  next bigint;
BEGIN
  SELECT id INTO inst FROM machine_instances
   WHERE host_kind = 'swarm' AND host_id = NEW.swarm_id AND status = 'active'
   FOR UPDATE;
  IF inst IS NULL OR EXISTS (SELECT FROM machine_inbox WHERE instance_id = inst AND dedupe_key = dedupe) THEN
    RETURN NULL;
  END IF;
  SELECT count(*),
         count(*) FILTER (WHERE completion IS NOT NULL AND status = 'done'),
         count(*) FILTER (WHERE completion IS NOT NULL AND status = 'failed'),
         count(*) FILTER (WHERE completion IS NOT NULL AND status = 'canceled')
    INTO total, done, failed, canceled
    FROM board_items WHERE swarm_id = NEW.swarm_id AND item_group = NEW.item_group;
  outcome := CASE WHEN failed > 0 THEN 'failed'
                  WHEN canceled > 0 THEN 'canceled'
                  WHEN total > 0 AND done = total THEN 'done' END;
  IF outcome IS NULL THEN
    RETURN NULL;
  END IF;
  UPDATE machine_instances SET next_seq = next_seq + 1, needs_pump = true, updated_at = now()
   WHERE id = inst RETURNING next_seq - 1 INTO next;
  INSERT INTO machine_inbox (id, instance_id, org_id, seq, kind, name, payload, author_kind, trust,
                             sender, hop, dedupe_key)
  VALUES ('bg' || replace(gen_random_uuid()::text, '-', ''), inst, NEW.org_id, next, 'board',
          'group_settled',
          jsonb_build_object('group', NEW.item_group, 'outcome', outcome, 'total', total,
            'done', done, 'failed', failed, 'canceled', canceled,
            'pending', total - done - failed - canceled,
            'items', (SELECT coalesce(jsonb_agg(jsonb_build_object('id', id, 'key', item_key,
                                'status', status) ORDER BY created_at, id), '[]'::jsonb)
                        FROM (SELECT id, item_key, status, created_at FROM board_items
                               WHERE swarm_id = NEW.swarm_id AND item_group = NEW.item_group
                               ORDER BY created_at, id LIMIT 200) g)),
          'engine', 'private', 'board', 0, dedupe);
  RETURN NULL;
END $$;
-- Not `UPDATE OF completion`: `board_settle` (a BEFORE trigger) sets it,
-- and column triggers only see the statement's own SET list.
CREATE CONSTRAINT TRIGGER board_group_settlement AFTER UPDATE ON board_items
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    WHEN (NEW.item_group IS NOT NULL AND NEW.completion IS NOT NULL AND OLD.completion IS NULL)
    EXECUTE FUNCTION board_group_settle();
