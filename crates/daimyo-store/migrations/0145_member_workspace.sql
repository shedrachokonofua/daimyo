-- Widen the source vocabulary without rewriting old mounts. The session
-- source names no external resource and starts with an empty journal.
ALTER TABLE vfs_mounts DROP CONSTRAINT vfs_mounts_source_kind_check,
    ADD CONSTRAINT vfs_mounts_source_kind_check CHECK (
        source_kind IN ('repo','fileset','artifact','scratch','cache')
        OR (source_kind='workspace' AND source_name='session' AND path='/work')
    );

-- Eviction can delete the binding without a final sync. Leave the last
-- committed version intact, revoking only this container's live copy.
CREATE FUNCTION revoke_member_workspace() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND NEW.session_id IS NOT DISTINCT FROM OLD.session_id THEN
        RETURN NULL;
    END IF;
    UPDATE vfs_mounts SET live_at=NULL, live_epoch=NULL, updated_at=now()
    WHERE org_id=OLD.org_id AND session_id=OLD.session_id
      AND live_at='swarm-sandbox:'||OLD.sandbox_id||'/'||OLD.slot||'/'||OLD.session_id||':'||path;
    RETURN NULL;
END $$;
CREATE TRIGGER revoke_member_workspace
    AFTER DELETE OR UPDATE OF session_id ON swarm_sandbox_slots
    FOR EACH ROW WHEN (OLD.session_id IS NOT NULL)
    EXECUTE FUNCTION revoke_member_workspace();
