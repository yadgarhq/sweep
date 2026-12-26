//! `yadgar-sweep`: the shared retention-sweep loop for every `-db` (ADR-1721).
//!
//! The crate owns the loop and its policy once, for every consumer: a pass on
//! boot and then every interval, one cutoff per pass from the engine's clock,
//! one READ COMMITTED transaction per batch, the stop rule, the error policy
//! and the metrics. It knows no table: the owner supplies the statement.
//!
//! This crate is empty. Stage BC of `plans/the-background-modules.md`
//! (yaadgaar #1036) writes the MariaDB arm, and stage BCP the PostgreSQL arm.
