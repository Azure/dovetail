-- Copyright (c) Microsoft Corporation.
-- Licensed under the MIT License.
-- Measure files, not rows: scanning the value data would warm the read workload.
-- Include leaf partitions recursively, including the live and retained tiers.
WITH RECURSIVE relations(root, oid) AS (
    VALUES ('kv_events', 'kv_events'::regclass::oid), ('kv_latest', 'kv_latest'::regclass::oid)
    UNION ALL
    SELECT r.root, i.inhrelid FROM relations r JOIN pg_inherits i ON i.inhparent = r.oid
), sizes AS (
    SELECT root, sum(pg_table_size(oid)) AS table_bytes, sum(pg_indexes_size(oid)) AS index_bytes
    FROM relations GROUP BY root
)
SELECT json_build_object(
    'database_bytes', pg_database_size(current_database()),
    'relations', (SELECT json_object_agg(root, json_build_object(
        'table_bytes', table_bytes, 'index_bytes', index_bytes)) FROM sizes),
    'wal_position_bytes', pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0'),
    'visible_revision', (SELECT visible_revision FROM revision_watermark WHERE id),
    'compacted_revision', (SELECT compacted_revision FROM kv_compaction WHERE id = 1)
);
