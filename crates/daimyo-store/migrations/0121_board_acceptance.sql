-- Acceptance (INV-BOARD-9): a ruling on a `done` item by someone other than
-- whoever did the work — the owner, a reviewer member, the swarm's machine,
-- or a workflow (after an approval). Memory upkeep learns only from
-- accepted items. Written once; daimyo-kernel `board::acceptable` decides,
-- and this trigger refuses self-acceptance and any rewrite.
ALTER TABLE board_items
    ADD COLUMN accepted_by text,
    ADD COLUMN accepted_at timestamptz,
    ADD CONSTRAINT board_accepted_done CHECK (accepted_by IS NULL OR status = 'done');

CREATE FUNCTION board_accept_once() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF OLD.accepted_by IS NOT NULL THEN
   NEW.accepted_by := OLD.accepted_by;
   NEW.accepted_at := OLD.accepted_at;
 ELSIF NEW.accepted_by IS NOT NULL AND (NEW.accepted_by = NEW.assignee
       OR NEW.accepted_by = NEW.completion->>'author') THEN
   RAISE EXCEPTION 'a board item is not accepted by its own worker'
     USING ERRCODE = 'check_violation';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER board_acceptance BEFORE UPDATE OF accepted_by, accepted_at ON board_items
    FOR EACH ROW EXECUTE FUNCTION board_accept_once();
