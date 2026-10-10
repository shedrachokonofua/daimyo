-- Revisions of a deleted agent stay for history but are retired (§6.5): a
-- retired revision is never ready and never resolves, pinned or `latest`, so
-- an agent created again under the same name cannot run the deleted agent's
-- revisions. Its own revisions number after them.
ALTER TABLE revisions ADD COLUMN retired_at timestamptz;

-- Agents deleted before this column existed left their revisions ready.
UPDATE revisions AS revision
SET retired_at = now(),
    ready = false,
    conditions = COALESCE(
        (SELECT jsonb_agg(condition)
         FROM jsonb_array_elements(revision.conditions) AS condition
         WHERE condition->>'type' <> 'Ready'),
        '[]'::jsonb
    ) || jsonb_build_array(jsonb_build_object(
        'type', 'Ready',
        'status', 'False',
        'reason', 'AgentDeleted',
        'message', 'the agent was deleted; the revision is kept for history',
        'lastTransitionTime', to_jsonb(now())
    ))
WHERE NOT EXISTS (
    SELECT 1 FROM agents
    WHERE agents.org_id = revision.org_id AND agents.name = revision.agent
);
