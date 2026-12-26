# sweep

`yadgar-sweep`: the shared retention-sweep loop for every `-db` service
(ADR-1721). task-db, project-db and memory-db use it for claims. Each content
`-db` uses it for tombstones. audit-db's AU5 sweep adopts it.

The crate owns the loop and its policy once. It knows no table: the owner
supplies the statement. It builds no gRPC client (ADR-1619).

## Status

Stage BC of `plans/the-background-modules.md` in `yadgarhq/docs` (yaadgaar
#1036): the loop, its policy and the MariaDB arm. Stage BCP adds the
PostgreSQL arm. The consumers are task-db (B1, B4), project-db (B2),
memory-db (M21), audit-db (AU5), wiki-db (W11) and each content `-db`'s
tombstone stage.

## What the crate owns

- A pass on boot, then a pass every `interval` after the previous one ends.
  The owner spawns the loop after its migrations.
- One cutoff per pass, read from the engine's clock
  (`SELECT NOW() - INTERVAL ? DAY`). Every batch of the pass gets it.
- One transaction per batch at READ COMMITTED, set as ADR-0513 sets it:
  `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` without `SESSION`, on a
  connection from `acquire`, before `begin`.
- The stop rule: a batch that deletes fewer than `batch_size` units, or
  `batch_cap` batches, ends the pass.
- The error policy. 1213 is tried at most 3 times in all per batch; the third
  stops the pass. 1205 stops the pass at once. Any other error (the store
  unreachable, a pool timeout) stops the pass. No error ends the loop or the
  process.
- The metrics: `yadgar_<module>_<kind>s_deleted_total`,
  `yadgar_<module>_<kind>_sweep_total{outcome}` (`ok`, `capped`, `deadlock`,
  `unavailable`) and
  `yadgar_<module>_<kind>_sweep_last_success_timestamp_seconds` (set on `ok`).
- Shutdown: the batch in flight commits or rolls back whole. No batch starts
  after the signal. A pass that the signal stops reports `capped`.
- Logs of the module, the kind, the outcome and the counts only. An error is
  logged by its class (for example `engine error 1213`), never by its message.

## What the owner supplies

A `SweepSpec` and one `Batch` function:

```rust
let spec = SweepSpec::new("taskdb", "claim", retention_days, 1000, 100,
                          Duration::from_secs(3600))?;
let handle = yadgar_sweep::spawn(pool, spec, MyBatch, shutdown);
```

`Batch::run` gets the open transaction's connection, the pass's `Cutoff` and
the limit. It runs the owner's statement, for example
`DELETE FROM t FORCE INDEX (ix_t_created) WHERE created_at < ? ORDER BY
created_at LIMIT ?`, and returns how many units it deleted. It must not
commit. **Return fewer than the limit only when nothing older than the cutoff
is left**: a short batch ends the pass. A children-first erase may run several
statements and fill the batch across parents.

Bind the cutoff with `.bind(&cutoff)`: it is the engine's text
(`YYYY-MM-DD hh:mm:ss`), which MariaDB converts to the column's temporal
type. `Cutoff::epoch_seconds` gives the same instant as epoch seconds.

## Tests

The suites need a real MariaDB 11.8 in `YADGAR_TEST_DSN`, for example
`mysql://root:ci@127.0.0.1:3306/ci`. Each test makes its own `sweep_*`
database. The `test-support` feature adds `Hooks`: hold a batch open, run
after each batch, answer 1213 or 1205, and observe each pass's end. No
service enables it.
