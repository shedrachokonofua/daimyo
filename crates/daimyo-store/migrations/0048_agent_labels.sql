-- Labels belong to the Agent CR metadata, not its revisioned spec.
ALTER TABLE agents ADD COLUMN labels jsonb NOT NULL DEFAULT '{}'::jsonb
    CHECK (jsonb_typeof(labels) = 'object');
