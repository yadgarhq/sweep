# sweep

`yadgar-sweep`: the shared retention-sweep loop for every `-db` service
(ADR-1721). task-db, project-db and memory-db use it for claims. Each content
`-db` uses it for tombstones. audit-db's AU5 sweep adopts it.

The crate owns the loop and its policy once. It knows no table: the owner
supplies the statement. It builds no gRPC client (ADR-1619).

## Status: repository skeleton only

This repository holds the shared-crate scaffolding copied from `yadgarhq/store`
and `yadgarhq/telemetry`: the CI caller workflows, the pre-commit hooks,
Dependabot, the licence and the build configuration. The crate is empty.

Stage BC of `plans/the-background-modules.md` in `yadgarhq/docs` (yaadgaar
#1036) writes the MariaDB arm. Stage BCP writes the PostgreSQL arm.
