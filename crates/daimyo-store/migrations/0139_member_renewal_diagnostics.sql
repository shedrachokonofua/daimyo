-- Keep only the latest failure category, never the principal or provider error.
ALTER TABLE swarm_member_specs
    ADD COLUMN renewal_error text,
    ADD COLUMN renewal_failed_at timestamptz;
