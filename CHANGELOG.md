2.3.2 (2026-12-28)
-------------------
**Fixes**
- Keep the catalog's column selection when a stream selects columns. `refresh_streams_schema`, which runs at the
  start of every sync, replaced every column's metadata with a fresh discovery, which has no `selected`, so
  `should_sync_column` fell back to its default and every column was synced in every replication method, whatever
  the catalog selected or excluded: a column excluded with Meltano's `!stream.column` still reached the target.
  A stream with any column `selected: true` (Meltano's `stream.*` or `stream.column`) now keeps each column's
  `selected`, so an excluded column stays out; a column added since the catalog was built still gets the default.
- A stream selected whole (`public-orders`, no property pattern) syncs every column, as before. Meltano deselects
  every column (`!*.*`) before applying `select`, so its columns are all `selected: false`; that still means "all".
  To exclude a column, select the stream with `.*` first: `public-orders.*` and `!public-orders.secret`.
  Also released as 2.1.3 from `release/v2.1.x`. With this, `master` has every change released on that line
  (2.1.1 and 2.1.2 are in 2.3.1).

2.3.1 (2026-12-11)
-------------------
**Fixes**
- LOG_BASED: cast array and hstore values on one cached connection per database instead of opening a new connection
  for every value. Opening one per value (~40 ms with TLS) held replication of tables with array columns to ~25–75
  rows/s, and a bulk update of such a table stalled the whole job for hours. The connection is autocommit, with TCP
  keepalives and a 60 s statement timeout, and is reopened once if it breaks. Output is unchanged.
  Also released as 2.1.1 from `release/v2.1.x`.
- LOG_BASED: pass array values to the cast as a SQL literal. A value containing `$stitch_quote$` ended the dollar
  quote and ran the rest as SQL; on the cached connection a `SET` run that way also lasted for every later cast.
- LOG_BASED: open the cast connection with a 30 s TCP user timeout. If the network silently dropped traffic while a
  cast was waiting for its result, the run hung for ~15 minutes, as keepalives don't probe while data is unacknowledged.

2.3.0 (unreleased)
-------------------
**Changes**
- LOG_BASED: with `break_at_end_lsn` (the default), stop once the server reports a position (`wal_end`) at or past
  `end_lsn`, the WAL position when the run started. The server only reports a position past a commit after it has sent
  that transaction's changes, so the run has everything committed before it started. Caught-up runs used to wait for a
  change committed after the start, `logical_poll_total_seconds` or `max_run_seconds`. A run now ends in seconds on a
  quiet database, and writes made during the run go to the next one.
- LOG_BASED: when a run stops that way having received nothing past its bookmark, confirm and bookmark the server's
  `wal_end`. The wal up to it has no changes to the selected tables, and without this the slot would keep it until one
  of them changed, since the run no longer stays connected long enough for psycopg2 to confirm keepalive positions.

2.2.0 (2026-11-06)
-------------------
**Changes**
- LOG_BASED: when a run ends, bookmark the last wal message received instead of the one before it. A run that received
  a single change used to bookmark only the stream it belonged to, so a job selecting several tables kept restarting
  from the same lsn. Restarting from the bookmarked lsn can only resend the last transaction, as the old bookmark could.
- LOG_BASED: confirm the bookmark a run started from even when no newer message has arrived. On a quiet database every
  run after the last write gets that write's transaction again, and neither the bookmark nor the slot moved until the
  next write. Now psycopg2 can confirm the server's keepalive position past it.
- LOG_BASED: log how many wal messages a run received, the last one's lsn, the server's last `wal_end` and `end_lsn`
  when it ends.

2.1.0 (2026-11-02)
-------------------
First gopuff release. Covers everything on `master` since upstream 2.0.0; no code changes in this release itself.

**Fixes**
- LOG_BASED: confirming the slot no longer fails when a stream has no `lsn` bookmark yet; it falls back to the start LSN.
- INCREMENTAL: add the missing `ORDER BY` on a stream's first sync (upstream #209).

**Changes**
- LOG_BASED: streams still in their initial full-table phase are also read from the slot in the same run (upstream PR #144).
- LOG_BASED: log the committed state and the LSNs used when confirming the slot, and the final state.
- INCREMENTAL: optional `limit` config to bound long-running queries (upstream #211).
- Require Python >= 3.12; CI runs 3.12 and 3.13. `psycopg2-binary` is now `>=2.9.5`.
- Remove the PyPI publish workflow. This fork is installed from git tags, never from PyPI.

2.0.0 (2022-11-02)
-------------------
**Changes**
- LOG_BASED: Use wal2json format-version v2 to read WAL, require wal2json >= 2.3 to be installed on pg server.
- Bump `psycopg2-binary` from `2.9.4` to `2.9.5`

1.8.4 (2022-09-08)
-------------------
**Changes**
- INCREMENTAL: Use sub-query to trick PostreSQL into more efficient use of index.

1.8.3 (2022-01-18)
-------------------
**Fixes**
- INCREMENTAL: generate valid SQL to extract data from tables where no `replication_key_value` in the state file.

1.8.2 (2022-01-14)
-------------------
**Fixes**
- LOG_BASED: catch exceptions and emit current state upon exiting
- LOG_BASED: `max_run_seconds` only working when there are wal messages.
- LOG_BASED: Prevent high CPU utilization while waiting for wal messages.

**Changes**
- local database container for dev and test purposes.
- bump `psycopg2-binary` from `2.8.6` to `2.9.3`


1.8.1 (2021-09-23)
-------------------
**Fixes**
- LOG_BASED: Handle dates with year > 9999.
- INCREMENTAL & FULL_TABLE: Avoid processing timestamps arrays as timestamp

1.8.0 (2021-06-23)
-------------------

- Add discovering of partitioned tables.

1.7.1 (2020-10-13)
-------------------

- Parse data from json(b) when converting a row to a record message in log based replication method.

1.7.0 (2020-09-21)
-------------------

- Enable SSL mode if `ssl` option is 'true' in config

1.6.4 (2020-09-21)
-------------------

- Ensure generated Postgres replication slot name is valid
- Handle timestamps out of range

1.6.3 (2020-07-10)
-------------------

Fix data loss issue when running `LOG_BASED` due to the tap not sending new SCHEMA singer messages when source tables change structure, mainly new/renamed columns, which causes the target to not be up to date with the stream structure.
The tap now:
* Runs discovery for selected stream at the beginning of sync to send up to date SCHEMA singer messages
* When new columns are detected in WAL payloads, then run discovery for the stream and send new SCHEMA message.

1.6.2 (2020-05-18)
-------------------

- Fixed issue when JSON type not converted to dictionary

1.6.1 (2020-05-07)
-------------------

- Fixed an issue when existing replication slot not found

1.6.0 (2020-04-20)
-------------------

- Enable `LOG_BASED` to replicate multiple databases by multiple taps
- Fix extracting data from tables with space in the name

1.5.3 (2020-03-31)
-------------------

- Minor loggin change

1.5.2 (2020-03-10)
-------------------

- Backward compatibility fix for PG version > 10

1.5.1 (2020-03-10)
-------------------

- Support session `wal_sender_timeout` setting

1.4.1 (2020-02-27)
-------------------

- Remove unused timestamps in logical replication

1.4.0 (2020-02-19)
-------------------

- Make logging customizable

1.3.1 (2020-01-08)
-------------------

- Support for jsonb column type

1.3.0 (2019-11-15)
-------------------

- Add `break_at_end_lsn` setting
- Add `max_run_seconds` setting
- Only send feedback when `lsn_comitted` has increased
- Remove some incompatible singer tap-postgres code

1.2.1 (2020-11-11)
-------------------

- Minor error handling optimization

1.2.0 (2020-11-04)
-------------------

- Bump psycopg2 to `2.8.4`
- Rely on psycopg2 to send keep-alive status updates to source

1.1.9 (2020-10-18)
-------------------

- Fix error handling condition if state file cannot be opened to read latest commit position

1.1.8 (2020-10-14)
-------------------

- Remove database_name from stream-id
- Remove LOG_BASED stream bookmarks from state if it has been de-selected in catalogue
- Convert values in time with timezone columns to UTC

1.1.7 (2020-10-04)
-------------------

- Bug fixes and stability improvements

1.1.6 (2020-09-20)
-------------------

- Remove include_schemas_in_destination_stream_name and always add schema name to stream
- Fix regression bug
- Only request selected tables from wal2json

1.1.5 (2020-09-09)
-------------------

- Untracked dev changes

1.1.2 (2020-08-12)
-------------------

- Untracked dev changes

1.1.1 (2020-07-25)
-------------------

- Bump psycopg2 to `2.8.3`
- Also very fast, but due to the PostgreSQL session memory limit, will fail for very large transactions

1.1.0 (2020-07-24)
-------------------

- Untracked dev changes

1.0.9 (2020-07-17)
-------------------

- Untracked dev changes

1.0.8 (2020-07-11)
-------------------

- Keep-alive feedback message sent to the source server is now only sent every 5 seconds

1.0.7 (2020-07-01)
-------------------

- Lsn position is no longer flushed at the end of the run, but only at the start of the next run

1.0.6 (2020-07-01)
-------------------

- Only search for DB specific slot
- Improve version detection and control
- Clarify Update Bookmark Period

1.0.5 (2020-06-27)
-------------------

- Lower default `poll_total_seconds`
- When no data is received, poll every 5 seconds for 15 seconds total
- Do not flush lsn at the end of a run, but at the start of the next run

1.0.4 (2020-06-25)
-------------------

- Some postgres instances do not have hstore available. do not make that assumption
- hstore rec must exist && must have an installed version to use hstore
- Send all stream schemas before syncing for binlog
- dsn string was causing encoding issues for a client with backslashes in their password
- Change bookmark property from primary key to replication key
- Only fetch the end_lsn if a log based stream is in play.  aurora, for instances, does not support lsns
- Do NOT consume message if its lsn > the global end_lsn for that tap run
- Don't break logical replication just because we haven't seen a message in 10 seconds

1.0.3 (2020-05-28)
-------------------

- Initial release with updated `README.md`








