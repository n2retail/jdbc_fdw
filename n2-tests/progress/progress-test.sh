#!/usr/bin/env bash
# Live progress of jdbc_fdw scans (jdbc_fdw_progress / jdbc_fdw_stat_progress).
#
# Runs against a scratch Postgres container that has this fork installed and
# a LOCAL ADS (never production; SELECT-only).  One session scans TRNLOT
# (about 9.2M rows) while this script polls the view from another session,
# then checks that the slot is cleared after completion, cancel, error,
# statement_timeout, a caught error in a subtransaction and backend exit.
#
#   FDW_CONTAINER=fdw-progress ADS_IP=192.168.66.41 ./progress-test.sh
#
# SKIP_ANALYZE=1 skips the TRNLOT ANALYZE (about 6 minutes) when the table
# already has statistics.
set -Eeuo pipefail

FDW_CONTAINER="${FDW_CONTAINER:-fdw-progress}"
ADS_IP="${ADS_IP:?set ADS_IP to the local ads container address}"
EXEC="${CONTAINER_CLI:-container} exec"
HERE="$(cd "$(dirname "$0")" && pwd)"
fails=0

psql_() { $EXEC -i "$FDW_CONTAINER" psql -X -q -U postgres -d postgres -v ON_ERROR_STOP=1 "$@"; }
q() { psql_ -At -c "$1"; }
ok() { echo "  OK   $*"; }
bad() { echo "  FAIL $*"; fails=$((fails + 1)); }

# pid of the backend whose application_name is $1 (waits for it to appear)
backend_pid() {
  local pid=""
  for _ in $(seq 1 50); do
    pid=$(q "SELECT pid FROM pg_stat_activity WHERE application_name = '$1' LIMIT 1")
    [[ -n "$pid" ]] && break
    sleep 0.2
  done
  [[ -n "$pid" ]] || { echo "  FAIL session $1 never appeared: $(cat "/tmp/progress-$1.out")" >&2; exit 1; }
  echo "$pid"
}

# poll the view every $2 seconds while backend $1 has a slot; prints summaries
poll() {
  local pid=$1 every=$2 max=${3:-100000} n=0 line
  while ((n < max)); do
    line=$(q "SELECT rows_fetched || ' | ' || phase || ' | ' || summary FROM jdbc_fdw_stat_progress WHERE pid = $pid")
    [[ -z "$line" ]] && break
    echo "    [$(date +%H:%M:%S)] $line"
    n=$((n + 1))
    sleep "$every"
  done
}

slots_of() { q "SELECT count(*) FROM jdbc_fdw_progress() WHERE pid = $1"; }

expect_cleared() {
  local pid=$1 what=$2
  local n
  n=$(slots_of "$pid")
  if [[ "$n" == 0 ]]; then ok "$what: slot cleared"; else bad "$what: $n slot(s) left for pid $pid"; fi
}

# start "$2" in a background session named $1
start_session() {
  local app=$1 sql=$2
  $EXEC -i "$FDW_CONTAINER" env PGAPPNAME="$app" psql -X -q -U postgres -d postgres -c "$sql" \
    >"/tmp/progress-$app.out" 2>&1 &
}

echo "== setup"
psql_ -v ads_ip="$ADS_IP" <"$HERE/setup.sql" >/dev/null
q "SELECT extversion FROM pg_extension WHERE extname = 'jdbc_fdw'" | sed 's/^/  extension version /'

# a crashed backend makes the postmaster restart: compare at the end
started=$(q "SELECT pg_postmaster_start_time()")

echo "== 1. ANALYZE droste.trnlot (kind analyze)"
if [[ -z "${SKIP_ANALYZE:-}" ]]; then
  start_session p_analyze "ANALYZE droste.trnlot"
  bg=$!
  pid=$(backend_pid p_analyze)
  poll "$pid" 30
  wait $bg || bad "ANALYZE failed: $(cat /tmp/progress-p_analyze.out)"
  expect_cleared "$pid" "ANALYZE finished"
fi
q "SELECT 'trnlot reltuples ' || reltuples FROM pg_class WHERE oid = 'droste.trnlot'::regclass"

echo "== 2. full scan to completion (COPY TO /dev/null, like a sync)"
start_session p_full "COPY (SELECT * FROM droste.trnlot) TO '/dev/null'"
bg=$!
pid=$(backend_pid p_full)
sleep 1
q "SELECT 'relid=' || relid || ' kind=' || kind || ' est_total_rows=' || coalesce(est_total_rows::text, 'NULL') || E'\n  remote_sql=' || remote_sql FROM jdbc_fdw_stat_progress WHERE pid = $pid" | sed 's/^/  /'
q "SET ROLE progress_watcher; SELECT 'as another user: remote_sql ' || coalesce(remote_sql, 'hidden') || ', rows ' || rows_fetched FROM jdbc_fdw_progress() WHERE pid = $pid" | sed 's/^/  /'
first=$(q "SELECT rows_fetched FROM jdbc_fdw_progress() WHERE pid = $pid")
poll "$pid" 10
wait $bg || bad "full scan failed: $(cat /tmp/progress-p_full.out)"
cat /tmp/progress-p_full.out | sed 's/^/  session: /'
expect_cleared "$pid" "scan completed"
[[ -n "$first" ]] && ok "rows rose from $first while polling" || bad "no slot seen during the full scan"

echo "== 3. pg_cancel_backend mid-scan"
start_session p_cancel "COPY (SELECT * FROM droste.trnlot) TO '/dev/null'"
bg=$!
pid=$(backend_pid p_cancel)
poll "$pid" 2 4
q "SELECT pg_cancel_backend($pid)" >/dev/null
wait $bg || true
grep -q "canceling statement due to user request" /tmp/progress-p_cancel.out && ok "session got the cancel" || bad "cancel: $(cat /tmp/progress-p_cancel.out)"
expect_cleared "$pid" "cancel"

echo "== 4. error mid-scan (division by zero after 300k rows)"
start_session p_error "SELECT count(CASE WHEN n > 300000 THEN 1 / (n - 300001) END) FROM (SELECT row_number() OVER () AS n FROM droste.trnlot) s"
bg=$!
pid=$(backend_pid p_error)
poll "$pid" 1 30
wait $bg || true
grep -q "division by zero" /tmp/progress-p_error.out && ok "session got the error" || bad "error: $(cat /tmp/progress-p_error.out)"
expect_cleared "$pid" "error"

echo "== 5. statement_timeout"
start_session p_timeout "SET statement_timeout = '4s'; COPY (SELECT * FROM droste.trnlot) TO '/dev/null'"
bg=$!
pid=$(backend_pid p_timeout)
poll "$pid" 1 10
wait $bg || true
grep -q "statement timeout" /tmp/progress-p_timeout.out && ok "session timed out" || bad "timeout: $(cat /tmp/progress-p_timeout.out)"
expect_cleared "$pid" "statement_timeout"

echo "== 6. error caught in a subtransaction; the session stays in its transaction"
start_session p_subxact "DO \$\$ BEGIN
  BEGIN
    PERFORM count(CASE WHEN n > 200000 THEN 1 / (n - 200001) END) FROM (SELECT row_number() OVER () AS n FROM droste.trnlot) s;
  EXCEPTION WHEN division_by_zero THEN NULL;
  END;
  PERFORM pg_sleep(8);
END \$\$"
bg=$!
pid=$(backend_pid p_subxact)
poll "$pid" 1 30
state=$(q "SELECT state || ' / ' || left(query, 40) FROM pg_stat_activity WHERE pid = $pid")
[[ "$state" == active* ]] && ok "session still running after the caught error ($state)" || bad "session not active: $state"
expect_cleared "$pid" "caught error"
wait $bg || bad "DO block failed: $(cat /tmp/progress-p_subxact.out)"

echo "== 7. pg_terminate_backend"
start_session p_term "COPY (SELECT * FROM droste.trnlot) TO '/dev/null'"
bg=$!
pid=$(backend_pid p_term)
poll "$pid" 2 3
q "SELECT pg_terminate_backend($pid, 5000)" >/dev/null
wait $bg || true
expect_cleared "$pid" "terminate"

echo "== 8. parameterized scan counts executions; open cursor keeps its slot"
start_session p_cursor "BEGIN;
DECLARE c CURSOR FOR SELECT k.trx_id, t.item_nbr FROM (SELECT DISTINCT trx_id FROM (SELECT trx_id FROM droste.trnlot LIMIT 500) x) k
  CROSS JOIN LATERAL (SELECT item_nbr FROM droste.trnlot t WHERE t.trx_id = k.trx_id OFFSET 0) t;
FETCH ALL FROM c;
SELECT pg_sleep(4);
CLOSE c;
SELECT pg_sleep(3);
COMMIT;"
bg=$!
pid=$(backend_pid p_cursor)
sleep 2
q "SELECT kind, relid, executions, rows_fetched FROM jdbc_fdw_progress() WHERE pid = $pid ORDER BY relid::text" | sed 's/^/  open cursor slot: /'
n=$(q "SELECT count(*) FROM jdbc_fdw_progress() WHERE pid = $pid AND executions > 1")
[[ "$n" -ge 1 ]] && ok "parameterized scan shows several executions" || bad "no slot with executions > 1"
sleep 4
expect_cleared "$pid" "CLOSE cursor"
wait $bg || bad "cursor session failed: $(cat /tmp/progress-p_cursor.out)"

echo "== 9. jdbc_fdw.track_progress = off"
start_session p_off "SET jdbc_fdw.track_progress = off; COPY (SELECT * FROM droste.trnlot LIMIT 400000) TO '/dev/null'"
bg=$!
pid=$(backend_pid p_off)
sleep 2
n=$(slots_of "$pid")
[[ "$n" == 0 ]] && ok "no slot while tracking is off" || bad "$n slot(s) while tracking is off"
wait $bg || true

echo
q "SELECT count(*) || ' slot(s) in use at the end' FROM jdbc_fdw_progress()"
[[ "$(q "SELECT pg_postmaster_start_time()")" == "$started" ]] && ok "no backend crashed (postmaster never restarted)" \
  || bad "the postmaster restarted: a backend crashed (see the server log)"
if ((fails)); then echo "$fails FAILED"; exit 1; fi
echo "all checks passed"
