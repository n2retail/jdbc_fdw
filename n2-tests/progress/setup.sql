-- Foreign tables for the progress test, against a LOCAL ADS only.  Run with
-- psql -v ads_ip=<address of the local ads container>.  SELECT-only:
-- the server is updatable 'false'.
\set ON_ERROR_STOP on
\set ads_url 'jdbc:extendedsystems:advantage://' :ads_ip ':6262;catalog=\\\\' :ads_ip ':6262\\data\\pomgr;LockType=compatible;TableType=cdx'

DROP SCHEMA IF EXISTS droste CASCADE;
DROP EXTENSION IF EXISTS jdbc_fdw CASCADE;
CREATE EXTENSION jdbc_fdw;
CREATE SERVER droste FOREIGN DATA WRAPPER jdbc_fdw OPTIONS (
  drivername 'com.extendedsystems.jdbc.advantage.ADSDriver',
  url :'ads_url',
  jarfile '/opt/droste/adsjdbc.jar',
  dialect 'ads',
  querytimeout '600',
  updatable 'false'
);
CREATE USER MAPPING FOR PUBLIC SERVER droste OPTIONS (username 'adssys', password 'unused');
CREATE SCHEMA droste;
IMPORT FOREIGN SCHEMA pomgr LIMIT TO (trnlot, pallet) FROM SERVER droste INTO droste;
ANALYZE droste.pallet;

-- an unprivileged role, to check that remote_sql is hidden from other users
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'progress_watcher') THEN
    CREATE ROLE progress_watcher LOGIN;
  END IF;
END $$;
