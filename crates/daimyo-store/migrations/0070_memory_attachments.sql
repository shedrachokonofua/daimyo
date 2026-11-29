-- Memory stores are attached per workload (SPEC-0004, §11c.3).
--
-- `memory_stores.owner` is the person a store belongs to, as the bare name
-- `users/<person>/` files use (§11c.2); empty means the store is shared. It
-- was read off a per-user namespace before; it is now a fact of the store,
-- set when the store is created.
--
-- `memory_attachments` records which stores a task or a session was given
-- when it was created, with the access and the caller's instructions. It is
-- the only record of that: a pod launch, a cold resume and a molecule run
-- resolve their mounts from it, and dreams, upkeep and recall find a store's
-- conversations through it. A session's turns are tasks of the session, so
-- they carry no rows of their own.

BEGIN;

ALTER TABLE memory_stores ADD COLUMN owner text NOT NULL DEFAULT '';

CREATE TABLE memory_attachments (
    org_id        text NOT NULL,
    workload_kind text NOT NULL CHECK (workload_kind IN ('task', 'session')),
    workload_id   text NOT NULL,
    store         text NOT NULL,
    access        text NOT NULL CHECK (access IN ('read', 'write')),
    instructions  text,
    attached_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, workload_kind, workload_id, store)
);

ALTER TABLE memory_attachments ENABLE ROW LEVEL SECURITY;

CREATE POLICY memory_attachments_org_isolation ON memory_attachments
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON memory_attachments TO daimyo_api, daimyo_engine;

-- Dreams, upkeep and recall ask which workloads attached a store.
CREATE INDEX memory_attachments_store_idx ON memory_attachments (org_id, store);

COMMIT;
