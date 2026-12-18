-- PostgreSQL 17. Sample counters, never statement text or bind parameters.
SELECT extract(epoch from clock_timestamp()),w.wal_bytes,w.wal_write,w.wal_sync,
 w.wal_write_time,w.wal_sync_time,c.num_timed,c.num_requested,c.write_time,c.sync_time,
 a.locked,a.wal_io,a.wal_lock,a.other_io,a.committing,a.audit,a.shards,
 (SELECT revision FROM batuta_revision WHERE id=1),
 (SELECT count(*) FROM batuta_record WHERE bucket='audit'),
 (SELECT count(*) FROM batuta_worker_queue)
FROM pg_stat_wal w CROSS JOIN pg_stat_checkpointer c CROSS JOIN (
 SELECT count(*) FILTER(WHERE wait_event_type='Lock') locked,
 count(*) FILTER(WHERE wait_event_type='IO' AND wait_event ILIKE 'WAL%') wal_io,
 count(*) FILTER(WHERE wait_event_type='LWLock' AND wait_event ILIKE 'WAL%') wal_lock,
 count(*) FILTER(WHERE wait_event_type='IO' AND wait_event NOT ILIKE 'WAL%') other_io,
 count(*) FILTER(WHERE lower(query) LIKE 'commit%') committing,
 count(*) FILTER(WHERE wait_event_type='Lock' AND query LIKE '%audit%') audit,
 count(*) FILTER(WHERE wait_event_type='Lock' AND query LIKE '%UPDATE batuta_run_epoch%') shards
 FROM pg_stat_activity WHERE state='active' AND pid<>pg_backend_pid()
) a;
\watch 3
