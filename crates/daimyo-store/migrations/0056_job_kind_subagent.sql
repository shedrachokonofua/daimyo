-- A native subagent job's kind is `subagent`, matching the term every major
-- coding-agent runtime uses and leaving `agent` to Daimyo's Agent resource
-- (docs/research/2026-10-30-delegation-naming.md).
UPDATE session_jobs SET kind = 'subagent' WHERE kind = 'agent';
