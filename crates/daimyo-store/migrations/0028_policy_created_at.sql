-- The creation time of each mirrored `Policy` CR (§7.4). An org's policy set
-- loads its policies by creation time, then name; a later CR whose policy id
-- an earlier one already holds is left out. Rows mirrored before this column
-- existed take the migration time and are re-mirrored with their CR's time
-- when the controller reconciles them.
ALTER TABLE policies ADD COLUMN created_at timestamptz NOT NULL DEFAULT now();
