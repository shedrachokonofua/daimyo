-- Sandboxes record the image their pod runs (§10.1): the class's fixed image,
-- or the digest a create supplied for a repository class. Rows written before
-- this migration have no recorded image; readers fall back to the class spec.
BEGIN;
ALTER TABLE sandboxes ADD COLUMN image text;
COMMIT;
