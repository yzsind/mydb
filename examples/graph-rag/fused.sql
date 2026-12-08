-- Run against a local wodenbase instance without an existing graph_rrf_demo database.
CREATE DATABASE graph_rrf_demo;
USE graph_rrf_demo;

CREATE TABLE chunks (
  tenant_id BIGINT NOT NULL,
  chunk_id BIGINT NOT NULL,
  body TEXT NOT NULL,
  embedding VECTOR(2) NOT NULL,
  quality_score INT NOT NULL,
  is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
  PRIMARY KEY (tenant_id, chunk_id),
  KEY quality_rank (tenant_id, is_deleted, quality_score, chunk_id),
  FULLTEXT KEY body_ft (body)
);
INSERT INTO chunks VALUES
 (7, 1, 'database query planning',  TO_VECTOR('[0,1]'), 20, FALSE),
 (7, 2, 'database query execution', TO_VECTOR('[1,0]'), 10, FALSE),
 (7, 3, 'replication snapshots',    TO_VECTOR('[0,1]'), 30, FALSE),
 (7, 4, 'database database',        TO_VECTOR('[1,0]'), 50, TRUE),
 (8, 2, 'database index design',    TO_VECTOR('[1,0]'), 40, FALSE);
CREATE INDEX chunks_hnsw ON chunks(embedding) USING HNSW WITH (metric=cosine);

CREATE GRAPH knowledge ANY PROPERTY GRAPH;
CREATE UNIQUE GRAPH INDEX seed_lookup ON knowledge NODE LABEL Entity (seed_key STRING);
SESSION SET GRAPH knowledge;
INSERT (root:Entity {seed_key:'7:query-planner', tenant_id:7}),
       (b:Passage {tenant_id:7, chunk_id:2}),
       (c:Passage {tenant_id:7, chunk_id:3}),
       (d:Passage {tenant_id:7, chunk_id:4}),
       (other:Passage {tenant_id:8, chunk_id:2}),
       (root)-[:CITES {tenant_id:7}]->(b), (root)-[:CITES {tenant_id:7}]->(d),
       (root)-[:CITES {tenant_id:8}]->(other), (b)-[:CITES {tenant_id:7}]->(c);
SESSION RESET GRAPH;

SET @search_sql = '
SELECT h.chunk_id, d.body, h.rrf_score, h.best_rank, h.match_count, h.rrf_details
FROM (
  SELECT ranked.* FROM (
    (SELECT tenant_id, chunk_id FROM chunks
     WHERE tenant_id = ? AND is_deleted = FALSE AND MATCH(body) AGAINST(?)
     ORDER BY MATCH(body) AGAINST(?) DESC, chunk_id LIMIT 100) AS lexical
    RRF
    (SELECT /*+ HNSW_EF(200) */ tenant_id, chunk_id FROM chunks
     WHERE tenant_id = ? AND is_deleted = FALSE
     ORDER BY COSINE_DISTANCE(embedding, TO_VECTOR(?)), chunk_id LIMIT 100) AS dense
    RRF
    (SELECT c.tenant_id, c.chunk_id
     FROM GRAPH_TABLE (
       knowledge
       MATCH p = ANY SHORTEST TRAIL (a:Entity {seed_key: ?, tenant_id: ?})
         -[e:CITES WHERE e.tenant_id = ?]->{1,3}(b:Passage {tenant_id: ?})
       COLUMNS (CAST(b.tenant_id AS INT64) AS tenant_id,
                CAST(b.chunk_id AS INT64) AS chunk_id,
                PATH_LENGTH(p) AS hops)
     ) g
     JOIN chunks c ON c.tenant_id = g.tenant_id AND c.chunk_id = g.chunk_id
     WHERE c.tenant_id = ? AND c.is_deleted = FALSE
     GROUP BY c.tenant_id, c.chunk_id
     ORDER BY MIN(g.hops), c.tenant_id, c.chunk_id LIMIT 100) AS graph_hits
    RRF
    (SELECT tenant_id, chunk_id FROM chunks WHERE tenant_id = ? AND is_deleted = FALSE
     ORDER BY quality_score DESC, chunk_id LIMIT 50) AS scalar_rank
    WITH (WEIGHTS=(1,1,0.8,0.3), SCORE_DETAILS=TRUE)
  ) ranked
  ORDER BY ranked.rrf_score DESC, ranked.best_rank, ranked.tenant_id, ranked.chunk_id
  LIMIT 20
) h
JOIN chunks d ON d.tenant_id = h.tenant_id AND d.chunk_id = h.chunk_id
ORDER BY h.rrf_score DESC, h.best_rank, h.tenant_id, h.chunk_id';

-- Set @graph_rrf_exact = 1 before running this file to use exact vector ranking.
SET @search_sql = IF(COALESCE(@graph_rrf_exact, 0) <> 0,
                     REPLACE(@search_sql, 'HNSW_EF(200)', 'NO_VECTOR_INDEX'), @search_sql);
SET @tenant = 7, @term = 'database', @query_vector = '[1,0]', @seed = '7:query-planner';
PREPARE graph_rrf_search FROM @search_sql;
EXECUTE graph_rrf_search USING @tenant, @term, @term, @tenant, @query_vector, @seed, @tenant, @tenant, @tenant, @tenant, @tenant;
DEALLOCATE PREPARE graph_rrf_search;

SET @analyze_sql = CONCAT('EXPLAIN ANALYZE FORMAT=TREE ', @search_sql);
PREPARE graph_rrf_analyze FROM @analyze_sql;
EXECUTE graph_rrf_analyze USING @tenant, @term, @term, @tenant, @query_vector, @seed, @tenant, @tenant, @tenant, @tenant, @tenant;
DEALLOCATE PREPARE graph_rrf_analyze;
