/*-------------------------------------------------------------------------
 *
 * progress.c
 *		  Live progress of foreign scans, readable from other sessions
 *
 * pg_stat_activity shows a long foreign scan only as "active".  Each backend
 * owns a few slots in shared memory and publishes the scans it is running:
 * remote SQL, start time, rows fetched so far, remote executions and the
 * planner's estimate.  jdbc_fdw_progress() reads every slot.
 *
 * Only the owning backend writes a slot, so updates take no lock.  Starting
 * and clearing a slot is bracketed by changecount (odd while writing, as in
 * PgBackendStatus); the counters are single atomic stores.
 *
 * Shared memory comes from shared_preload_libraries when jdbc_fdw is
 * preloaded, else (PostgreSQL 17+) from a named DSM segment created on first
 * use.  On PostgreSQL 16 without preloading, progress is not reported.
 *
 * A slot is cleared by the scan's end, by a callback on the scan's memory
 * context (error, cancel, subtransaction abort, dropped cursor) and at
 * backend exit.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "jdbc_fdw.h"

#include "access/htup_details.h"
#include "catalog/pg_authid.h"
#include "funcapi.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "storage/ipc.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"
#if PG_VERSION_NUM >= 170000
#include "storage/dsm_registry.h"
#endif

/* concurrent foreign scans tracked per backend (e.g. both sides of a join) */
#define JDBC_PROGRESS_SLOTS_PER_BACKEND 4
#define JDBC_PROGRESS_SQL_LEN 1024

#if PG_VERSION_NUM >= 170000
#define JDBC_MY_PROC_NUMBER MyProcNumber
#else
#define JDBC_MY_PROC_NUMBER (MyProc->pgprocno)
#endif

struct JdbcProgressSlot
{
	pg_atomic_uint32 changecount;	/* odd while the fields below change */
	int			pid;			/* 0 = free */
	Oid			dbid;
	Oid			userid;
	Oid			relid;			/* foreign table, or InvalidOid for a join */
	JdbcProgressKind kind;
	TimestampTz started_at;
	double		est_rows;		/* planner's rows per execution, -1 unknown */
	double		rel_tuples;		/* pg_class.reltuples, -1 unknown */
	pg_atomic_uint32 phase;		/* JdbcProgressPhase */
	pg_atomic_uint64 rows_fetched;
	pg_atomic_uint64 executions;	/* remote statements executed (rescans) */
	char		remote_sql[JDBC_PROGRESS_SQL_LEN];
	struct JdbcProgressOwner *owner;	/* owning backend's local pointer */
};

typedef struct JdbcProgressShared
{
	int			nslots;
	JdbcProgressSlot slots[FLEXIBLE_ARRAY_MEMBER];
} JdbcProgressShared;

/* Clears a slot when the memory of the scan that owns it goes away. */
typedef struct JdbcProgressOwner
{
	MemoryContextCallback cb;
	JdbcProgressSlot *slot;		/* NULL once released */
} JdbcProgressOwner;

bool		jdbc_track_progress = true;

static JdbcProgressShared *progress_shared = NULL;
static bool progress_unavailable = false;	/* PG16 without preload */
static bool exit_callback_registered = false;

static void jdbc_progress_release_owner(void *arg);

#if PG_VERSION_NUM >= 150000
static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;
#endif
static bool preloaded = false;

static Size
jdbc_progress_shmem_size(void)
{
	return add_size(offsetof(JdbcProgressShared, slots),
					mul_size(mul_size(MaxBackends, JDBC_PROGRESS_SLOTS_PER_BACKEND),
							 sizeof(JdbcProgressSlot)));
}

static void
jdbc_progress_init_shared(JdbcProgressShared *shared)
{
	int			i;

	shared->nslots = MaxBackends * JDBC_PROGRESS_SLOTS_PER_BACKEND;
	for (i = 0; i < shared->nslots; i++)
	{
		JdbcProgressSlot *slot = &shared->slots[i];

		memset(slot, 0, sizeof(JdbcProgressSlot));
		pg_atomic_init_u32(&slot->changecount, 0);
		pg_atomic_init_u32(&slot->phase, 0);
		pg_atomic_init_u64(&slot->rows_fetched, 0);
		pg_atomic_init_u64(&slot->executions, 0);
	}
}

#if PG_VERSION_NUM >= 150000
static void
jdbc_progress_shmem_request(void)
{
	if (prev_shmem_request_hook)
		prev_shmem_request_hook();
	RequestAddinShmemSpace(jdbc_progress_shmem_size());
}

static void
jdbc_progress_shmem_startup(void)
{
	bool		found;

	if (prev_shmem_startup_hook)
		prev_shmem_startup_hook();

	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	progress_shared = ShmemInitStruct("jdbc_fdw progress",
									  jdbc_progress_shmem_size(), &found);
	if (!found)
		jdbc_progress_init_shared(progress_shared);
	LWLockRelease(AddinShmemInitLock);
}
#endif

#if PG_VERSION_NUM >= 170000
static void
jdbc_progress_dsm_init(void *ptr)
{
	jdbc_progress_init_shared((JdbcProgressShared *) ptr);
}
#endif

/*
 * Called from _PG_init.  Under shared_preload_libraries the slots live in
 * the main shared memory segment; otherwise they are attached on first use.
 * (Before PostgreSQL 15 MaxBackends isn't known yet while preloading.)
 */
void
jdbc_progress_init(void)
{
	DefineCustomBoolVariable("jdbc_fdw.track_progress",
							 "Publish the progress of foreign scans for jdbc_fdw_progress().",
							 NULL,
							 &jdbc_track_progress,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

#if PG_VERSION_NUM >= 150000
	if (!process_shared_preload_libraries_in_progress)
		return;

	preloaded = true;
	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = jdbc_progress_shmem_request;
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = jdbc_progress_shmem_startup;
#endif
}

static void
jdbc_progress_on_exit(int code, Datum arg)
{
	int			base = JDBC_MY_PROC_NUMBER * JDBC_PROGRESS_SLOTS_PER_BACKEND;
	int			i;

	if (progress_shared == NULL)
		return;
	for (i = 0; i < JDBC_PROGRESS_SLOTS_PER_BACKEND; i++)
	{
		JdbcProgressSlot *slot = &progress_shared->slots[base + i];

		if (slot->pid != 0)
			jdbc_progress_end(slot);
	}
}

/*
 * The shared slots, or NULL when progress can't be reported in this server.
 */
static JdbcProgressShared *
jdbc_progress_attach(void)
{
	if (progress_shared != NULL || progress_unavailable)
		return progress_shared;

	if (!preloaded)
	{
#if PG_VERSION_NUM >= 170000
		bool		found;

		progress_shared = GetNamedDSMSegment("jdbc_fdw progress",
											 jdbc_progress_shmem_size(),
											 jdbc_progress_dsm_init, &found);
#else
		progress_unavailable = true;
		return NULL;
#endif
	}
	return progress_shared;
}

/*
 * Publish a scan that is about to run its remote statement.  Returns the
 * slot to pass to the other calls, or NULL when progress isn't tracked
 * (disabled, no shared memory, or more concurrent scans than slots).  The
 * slot is also released when owner_cxt is reset or deleted.
 */
JdbcProgressSlot *
jdbc_progress_start(JdbcProgressKind kind, Relation rel, const char *sql,
					double est_rows, MemoryContext owner_cxt)
{
	JdbcProgressShared *shared;
	JdbcProgressSlot *slot = NULL;
	JdbcProgressOwner *owner;
	int			procno = JDBC_MY_PROC_NUMBER;
	int			len;
	int			i;

	if (!jdbc_track_progress || (shared = jdbc_progress_attach()) == NULL)
		return NULL;
	if (procno < 0 || (procno + 1) * JDBC_PROGRESS_SLOTS_PER_BACKEND > shared->nslots)
		return NULL;

	/*
	 * before_shmem_exit: on_shmem_exit callbacks run after DSM segments are
	 * detached, when the slots may no longer be mapped.
	 */
	if (!exit_callback_registered)
	{
		before_shmem_exit(jdbc_progress_on_exit, (Datum) 0);
		exit_callback_registered = true;
	}

	/* only this backend writes its slots, so reading pid needs no lock */
	for (i = 0; i < JDBC_PROGRESS_SLOTS_PER_BACKEND; i++)
	{
		JdbcProgressSlot *s = &shared->slots[procno * JDBC_PROGRESS_SLOTS_PER_BACKEND + i];

		if (s->pid == 0)
		{
			slot = s;
			break;
		}
	}
	if (slot == NULL)
		return NULL;

	/* palloc before touching the slot, so an OOM can't leave it claimed */
	owner = MemoryContextAlloc(owner_cxt, sizeof(JdbcProgressOwner));

	pg_atomic_fetch_add_u32(&slot->changecount, 1);
	pg_write_barrier();
	slot->pid = MyProcPid;
	slot->dbid = MyDatabaseId;
	slot->userid = GetUserId();
	slot->relid = rel ? RelationGetRelid(rel) : InvalidOid;
	slot->kind = kind;
	slot->started_at = GetCurrentTimestamp();
	slot->est_rows = est_rows;
	slot->rel_tuples = rel ? rel->rd_rel->reltuples : -1;
	pg_atomic_write_u32(&slot->phase, JDBC_PROGRESS_EXECUTING);
	pg_atomic_write_u64(&slot->rows_fetched, 0);
	pg_atomic_write_u64(&slot->executions, 0);
	len = pg_mbcliplen(sql, strlen(sql), JDBC_PROGRESS_SQL_LEN - 1);
	memcpy(slot->remote_sql, sql, len);
	slot->remote_sql[len] = '\0';
	pg_write_barrier();
	pg_atomic_fetch_add_u32(&slot->changecount, 1);

	owner->slot = slot;
	owner->cb.func = jdbc_progress_release_owner;
	owner->cb.arg = owner;
	MemoryContextRegisterResetCallback(owner_cxt, &owner->cb);
	slot->owner = owner;

	return slot;
}

/*
 * A remote statement is (re)executed: the scan waits for its first row.
 */
void
jdbc_progress_execute(JdbcProgressSlot *slot)
{
	if (slot == NULL)
		return;
	pg_atomic_write_u64(&slot->executions, pg_atomic_read_u64(&slot->executions) + 1);
	pg_atomic_write_u32(&slot->phase, JDBC_PROGRESS_EXECUTING);
}

/*
 * One more row was fetched.
 */
void
jdbc_progress_row(JdbcProgressSlot *slot)
{
	if (slot == NULL)
		return;
	pg_atomic_write_u64(&slot->rows_fetched, pg_atomic_read_u64(&slot->rows_fetched) + 1);
	if (pg_atomic_read_u32(&slot->phase) != JDBC_PROGRESS_FETCHING)
		pg_atomic_write_u32(&slot->phase, JDBC_PROGRESS_FETCHING);
}

/*
 * The scan is finished: free the slot.
 */
void
jdbc_progress_end(JdbcProgressSlot *slot)
{
	if (slot == NULL || slot->pid == 0)
		return;
	if (slot->owner != NULL)
		slot->owner->slot = NULL;
	pg_atomic_fetch_add_u32(&slot->changecount, 1);
	pg_write_barrier();
	slot->pid = 0;
	slot->owner = NULL;
	pg_write_barrier();
	pg_atomic_fetch_add_u32(&slot->changecount, 1);
}

static void
jdbc_progress_release_owner(void *arg)
{
	JdbcProgressOwner *owner = (JdbcProgressOwner *) arg;

	if (owner->slot != NULL)
		jdbc_progress_end(owner->slot);
}

PG_FUNCTION_INFO_V1(jdbc_fdw_progress);

/*
 * jdbc_fdw_progress()
 *		One row per foreign scan running in any backend.  The remote SQL is
 *		shown under the same rule as pg_stat_activity.query.
 */
Datum
jdbc_fdw_progress(PG_FUNCTION_ARGS)
{
#define JDBC_FDW_PROGRESS_COLS 12
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	JdbcProgressShared *shared;
	int			i;

	InitMaterializedSRF(fcinfo, 0);

	shared = jdbc_progress_attach();
	if (shared == NULL)
	{
		ereport(NOTICE,
				(errmsg("jdbc_fdw progress needs jdbc_fdw in shared_preload_libraries before PostgreSQL 17")));
		return (Datum) 0;
	}

	for (i = 0; i < shared->nslots; i++)
	{
		JdbcProgressSlot *s = &shared->slots[i];
		JdbcProgressSlot copy;
		Datum		values[JDBC_FDW_PROGRESS_COLS] = {0};
		bool		nulls[JDBC_FDW_PROGRESS_COLS] = {0};
		uint64		rows_fetched;
		uint64		executions;
		uint32		phase;

		if (s->pid == 0)
			continue;

		/* copy the descriptive fields consistently; counters are atomic */
		for (;;)
		{
			uint32		before = pg_atomic_read_u32(&s->changecount);

			pg_read_barrier();
			memcpy(&copy, s, offsetof(JdbcProgressSlot, phase));
			memcpy(copy.remote_sql, s->remote_sql, JDBC_PROGRESS_SQL_LEN);
			pg_read_barrier();
			if ((before & 1) == 0 && before == pg_atomic_read_u32(&s->changecount))
				break;
			CHECK_FOR_INTERRUPTS();
		}
		phase = pg_atomic_read_u32(&s->phase);
		rows_fetched = pg_atomic_read_u64(&s->rows_fetched);
		executions = pg_atomic_read_u64(&s->executions);
		if (copy.pid == 0)
			continue;
		copy.remote_sql[JDBC_PROGRESS_SQL_LEN - 1] = '\0';

		values[0] = Int32GetDatum(copy.pid);
		values[1] = ObjectIdGetDatum(copy.dbid);
		if (OidIsValid(copy.relid))
			values[2] = ObjectIdGetDatum(copy.relid);
		else
			nulls[2] = true;
		values[3] = CStringGetTextDatum(copy.kind == JDBC_PROGRESS_ANALYZE ? "analyze" : "scan");
		values[4] = CStringGetTextDatum(phase == JDBC_PROGRESS_FETCHING ? "fetching" : "executing");
		if (has_privs_of_role(GetUserId(), copy.userid) ||
			has_privs_of_role(GetUserId(), ROLE_PG_READ_ALL_STATS))
			values[5] = CStringGetTextDatum(copy.remote_sql);
		else
			nulls[5] = true;
		values[6] = TimestampTzGetDatum(copy.started_at);
		values[7] = Int64GetDatum((int64) rows_fetched);
		values[8] = Int64GetDatum((int64) executions);
		if (copy.est_rows >= 0)
			values[9] = Float8GetDatum(copy.est_rows);
		else
			nulls[9] = true;
		if (copy.rel_tuples >= 0)
			values[10] = Float8GetDatum(copy.rel_tuples);
		else
			nulls[10] = true;
		values[11] = ObjectIdGetDatum(copy.userid);

		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	return (Datum) 0;
}
