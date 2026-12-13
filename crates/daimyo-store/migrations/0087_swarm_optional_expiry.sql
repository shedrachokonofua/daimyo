-- Swarm expiry is optional when a swarm carries a budget (`00-read-first.md` §0.2 item 10).

ALTER TABLE swarms
    ALTER COLUMN ttl_s DROP NOT NULL,
    ALTER COLUMN expires_at DROP NOT NULL;
