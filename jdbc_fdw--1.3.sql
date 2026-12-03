/* contrib/jdbc_fdw/jdbc_fdw--1.3.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION jdbc_fdw" to load this file. \quit

CREATE OR REPLACE FUNCTION jdbc_fdw_version()
RETURNS pg_catalog.int4 STRICT
AS 'MODULE_PATHNAME' LANGUAGE C;

CREATE FUNCTION jdbc_exec (text, text)
RETURNS setof record
AS 'MODULE_PATHNAME','jdbc_exec'
LANGUAGE C STRICT PARALLEL RESTRICTED;

CREATE FUNCTION jdbc_fdw_handler()
RETURNS fdw_handler
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT;

CREATE FUNCTION jdbc_fdw_validator(text[], oid)
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT;

CREATE FOREIGN DATA WRAPPER jdbc_fdw
  HANDLER jdbc_fdw_handler
  VALIDATOR jdbc_fdw_validator;

-- One row per foreign scan (or ANALYZE) running in any backend.
CREATE FUNCTION jdbc_fdw_progress(
    OUT pid integer,
    OUT datid oid,
    OUT relid regclass,
    OUT kind text,
    OUT phase text,
    OUT remote_sql text,
    OUT started_at timestamptz,
    OUT rows_fetched bigint,
    OUT executions bigint,
    OUT est_rows float8,
    OUT rel_tuples float8,
    OUT usesysid oid)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'jdbc_fdw_progress'
LANGUAGE C STRICT VOLATILE PARALLEL RESTRICTED;

-- 9200000 -> '9.2M'
CREATE FUNCTION jdbc_fdw_format_count(float8)
RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
AS $$
SELECT CASE
    WHEN $1 >= 1e9 THEN round(($1 / 1e9)::numeric, 1) || 'G'
    WHEN $1 >= 1e6 THEN round(($1 / 1e6)::numeric, 1) || 'M'
    WHEN $1 >= 1e4 THEN round(($1 / 1e3)::numeric, 0) || 'k'
    ELSE round($1::numeric)::text
END
$$;

-- jdbc_fdw_progress() with the session's pg_stat_activity, an expected total
-- and a one-line summary such as
-- "fetched 4.1M of ~9.2M rows (45%) from trnlot in 2m10s, 31k rows/s".
-- The total is the planner's estimate for one execution of the scan (needs
-- ANALYZE on the foreign table) or reltuples for ANALYZE itself; it is NULL
-- when unknown and the percentage only applies to the first execution.
CREATE VIEW jdbc_fdw_stat_progress AS
SELECT p.pid,
       a.datname,
       a.usename,
       a.application_name,
       p.relid,
       p.kind,
       p.phase,
       p.started_at,
       t.elapsed,
       p.rows_fetched,
       p.executions,
       t.est_total_rows,
       CASE WHEN t.est_total_rows > 0 AND p.executions <= 1
            THEN least(100, round((100 * p.rows_fetched / t.est_total_rows)::numeric, 1))
       END AS pct,
       CASE WHEN t.secs > 0 THEN round((p.rows_fetched / t.secs)::numeric) END AS rows_per_sec,
       CASE WHEN p.phase = 'executing' AND p.rows_fetched = 0 THEN
           concat_ws(' ', t.prefix, 'waiting for the first row from', t.source, 'for', t.elapsed_text)
       ELSE
           concat_ws(' ', t.prefix,
               'fetched', jdbc_fdw_format_count(p.rows_fetched),
               CASE WHEN t.est_total_rows IS NOT NULL AND p.executions <= 1
                    THEN 'of ~' || jdbc_fdw_format_count(t.est_total_rows)
               END,
               'rows',
               CASE WHEN t.est_total_rows > 0 AND p.executions <= 1
                    THEN '(' || least(100, round(100 * p.rows_fetched / t.est_total_rows)) || '%)'
               END,
               CASE WHEN p.executions > 1 THEN 'over ' || p.executions || ' executions' END,
               'from', t.source,
               'in', t.elapsed_text
               || CASE WHEN t.secs >= 1
                       THEN ', ' || jdbc_fdw_format_count(p.rows_fetched / t.secs) || ' rows/s'
                       ELSE '' END)
       END AS summary,
       p.remote_sql,
       a.query
FROM jdbc_fdw_progress() p
LEFT JOIN pg_stat_activity a ON a.pid = p.pid
CROSS JOIN LATERAL (
    SELECT e AS elapsed,
           extract(epoch FROM e)::float8 AS secs,
           CASE WHEN e >= interval '1 hour' THEN to_char(e, 'FMHH24"h"FMMI"m"')
                WHEN e >= interval '1 minute' THEN to_char(e, 'FMMI"m"FMSS"s"')
                ELSE to_char(e, 'FMSS"s"') END AS elapsed_text,
           CASE WHEN p.kind = 'analyze' THEN p.rel_tuples
                WHEN p.relid IS NULL OR p.rel_tuples IS NOT NULL THEN p.est_rows
           END AS est_total_rows,
           CASE WHEN p.kind = 'analyze' THEN 'ANALYZE:' END AS prefix,
           coalesce(p.relid::text, 'a remote join or aggregate') AS source
    FROM (SELECT date_trunc('second', clock_timestamp() - p.started_at) AS e) e
) t;
