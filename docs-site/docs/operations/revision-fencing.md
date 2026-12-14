# Revision Fencing

Dovetail requires revision fencing before it can serve traffic, even on an empty database. Fencing gives each leader a new epoch so that a previous leader cannot continue writing under its old authority. The database records both the highest reserved revision and the revision visible to readers. They can differ, and revisions can skip ahead after a leadership change.

## Offline Initialization

Run `db fencing-init` before the first start or when upgrading a database that predates fencing. Repeat the procedure for each [independent store](../concepts/namespaces.md).

1. Create the PostgreSQL database and target schema if needed. Set `DOVETAIL_POSTGRES_DSN` to a writable connection string for the role and `search_path` Dovetail will use. The role must be able to create and alter Dovetail's tables and sequences. Back up existing data before upgrading.
2. Stop client writes, disable automatic restarts and deployment reconciliation, then stop **every Dovetail instance and other database writer**, including old binaries and direct SQL jobs. Check processes on every host and sessions on the database. Keep writers stopped throughout maintenance.
3. With [dovetail-ctl](../developer-guide/dovetail-ctl.md) on your `PATH`, run:

   ```bash
   export GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn
   dovetail-ctl db fencing-init --dsn="${DOVETAIL_POSTGRES_DSN:?}" --confirm-offline
   ```

   `--confirm-offline` is your confirmation; the CLI cannot establish that all writers have stopped. Adding `--dry-run` still requires both flags and skips the database connection entirely. It does not validate the DSN or permissions.
4. Check the reported epoch, durable revision and reservation. If you are importing a snapshot, complete the restore before startup. Otherwise start only fencing-capable binaries, check readiness and resume client traffic.

The command sets up the base schema and initializes fencing from existing revision high-water marks, with a minimum of 1. On a fresh database the first write normally gets revision 2. Running the command again checks existing fencing metadata without resetting the epoch or allocator. Restart Dovetail after changing the role's `search_path` or moving its tables.

## Runtime Limits

Two control connections count toward `--postgres-max-connections`. Allow for them when sizing the other pools. The default heartbeat is 5 seconds and the leadership lease is 15 seconds. Neither is a recovery-time guarantee.

The leader publishes a contiguous range of completed revisions before acknowledging writes. A client that receives `Unavailable` after a commit cannot assume the write failed. Check the resulting state before retrying a non-idempotent operation.

The `dovetail` executable handles `SIGINT` (Ctrl+C) by closing the server. On Linux, `SIGTERM` does not invoke that handler. During graceful shutdown, admitted operations have a 30-second grace period before forced cancellation. Cleanup may take longer. Wait for all instances to exit and verify database sessions rather than using a fixed delay before offline maintenance.

## Restore and Reset

Follow the offline checks above first. For a **restore**, follow [Restoring a Snapshot](../admin-guide/backup-recovery.md#restoring-a-snapshot). A running server rejects restore over gRPC.

Use **reset** only to empty the database. It deletes keys, events and leases and clears the compaction point. It preserves the cluster ID and does not rewind the revision counter. Back up the target, then inspect its ID:

```bash
export GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn
dovetail-ctl db info --dsn="${DOVETAIL_POSTGRES_DSN:?}"
```

Check that the database and schema are the ones you intend to erase. Set `CLUSTER_ID` to the displayed decimal cluster ID. The fenced reset runs without a countdown:

```bash
dovetail-ctl db reset --dsn="${DOVETAIL_POSTGRES_DSN:?}" \
  --force --confirm-cluster-id="${CLUSTER_ID:?}" --confirm-offline
```

On a fenced database, both operations establish a new epoch and close write admission before replacing data. The replacement and its revision floor commit together. The floor covers the previous reservation and, for restore, the imported event and compaction revisions. It can exceed the snapshot's maximum revision.

If the replacement transaction rolls back, admission stays closed. Keep writers stopped, investigate the error and verify the database state before retrying. After successful maintenance, restart Dovetail to reopen admission, verify the data, then restart clients and rebuild watches from fresh reads.
