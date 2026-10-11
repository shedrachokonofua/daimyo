-- Where a row came from (campaign 2 D-K2-1). The config controller's relist
-- removes mirrored rows whose CR is gone; rows the API or the server wrote
-- are no CR's and must survive it.
--
-- `workflows.origin`: `crd` (a mirrored Workflow CR) or `api` (script `:run`
-- or `:save`). Rows that predate the column take `api`, the one value a
-- relist never removes: the controller re-mirrors every live CR on its first
-- list, which sets `crd`, so only a CR deleted before this migration keeps
-- `api` and must be deleted by hand.
--
-- `agents.origin`: `crd` (a mirrored Agent CR) or `platform` (the built-in
-- `workflow-runner`, §11.5). Its name is reserved, so the existing row is
-- identified exactly by name and project.
ALTER TABLE workflows ADD COLUMN origin text NOT NULL DEFAULT 'api'
    CHECK (origin IN ('crd', 'api'));
ALTER TABLE agents ADD COLUMN origin text NOT NULL DEFAULT 'crd'
    CHECK (origin IN ('crd', 'platform'));
UPDATE agents SET origin = 'platform'
    WHERE name = 'workflow-runner' AND project = 'platform';
