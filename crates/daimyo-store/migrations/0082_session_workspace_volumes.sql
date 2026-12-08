-- Persistent block workspace PVCs and CSI VolumeSnapshots for Pod sessions,
-- plus hybrid grace-period PVC-to-VolumeSnapshot compaction.
ALTER TABLE sessions
    ADD COLUMN workspace_pvc TEXT,
    ADD COLUMN workspace_snapshot TEXT,
    ADD COLUMN workspace_pvc_detached_at TIMESTAMPTZ;

CREATE INDEX sessions_workspace_compaction_idx
    ON sessions (workspace_pvc_detached_at)
    WHERE workspace_pvc IS NOT NULL AND state = 'cold';
