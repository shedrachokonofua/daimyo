-- Embeddings as pgvector's `vector` (§11c.3). An embedding was a `real[]`
-- and a search worked the cosine out in SQL, one `unnest` of both arrays a
-- chunk: 0.6 seconds for one person's 4,800 recall chunks of 1,024
-- dimensions, and in proportion from there. pgvector's distance operator
-- does the same arithmetic in C. The search stays exact: it reads every
-- chunk the caller may read and no index stands in for them, so nothing is
-- missed and the column needs no fixed dimension.
--
-- 0026 kept to `real[]` because neither the dev image nor the platform's
-- shipped the extension. CloudNativePG's image has since (0.8.6 on aether),
-- and the dev and CI databases run `pgvector/pgvector:pg17-trixie`.
--
-- The extension is not trusted: `CREATE EXTENSION` needs a superuser. Where
-- the migrating role is none (a CloudNativePG cluster's owner), the
-- extension has to exist before this runs; `IF NOT EXISTS` is then a no-op,
-- which needs no privilege. The chart's `Database` object creates it
-- (`cnpg.extensions`, docs/ops/upgrades.md).

BEGIN;

CREATE EXTENSION IF NOT EXISTS vector;

-- A chunk the embedder could not be reached for had an empty array; a
-- vector has at least one dimension, so such a chunk now has none.
-- `EXTERNAL`: a vector of floats does not compress, and a search reads all
-- of them.
ALTER TABLE memory_chunks
    ALTER COLUMN embedding DROP DEFAULT,
    ALTER COLUMN embedding DROP NOT NULL,
    ALTER COLUMN embedding TYPE vector
        USING (CASE WHEN cardinality(embedding) = 0 THEN NULL ELSE embedding::vector END),
    ALTER COLUMN embedding SET STORAGE EXTERNAL;

ALTER TABLE transcript_chunks
    ALTER COLUMN embedding DROP DEFAULT,
    ALTER COLUMN embedding DROP NOT NULL,
    ALTER COLUMN embedding TYPE vector
        USING (CASE WHEN cardinality(embedding) = 0 THEN NULL ELSE embedding::vector END),
    ALTER COLUMN embedding SET STORAGE EXTERNAL;

-- A search compares vectors of the question's size and no other, and the
-- distance operator refuses a pair of two sizes. The size is kept beside
-- the vector so that the search can leave a chunk out without reading its
-- vector, which lives out of line: reading it to ask its size cost as much
-- as measuring its distance.
ALTER TABLE memory_chunks
    ADD COLUMN embedding_dims integer GENERATED ALWAYS AS (vector_dims(embedding)) STORED;
ALTER TABLE transcript_chunks
    ADD COLUMN embedding_dims integer GENERATED ALWAYS AS (vector_dims(embedding)) STORED;

COMMIT;
