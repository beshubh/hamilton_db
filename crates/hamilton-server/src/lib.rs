//! The HamiltonDB server: owns a database and serves it to clients over the
//! Postgres wire protocol (see the `wire` crate), one session per
//! connection.

pub mod config;
mod connection;
pub mod database;
mod extended;
pub mod logging;
mod server;

pub use database::{Database, Options, Session};
pub use server::{DEFAULT_PORT, Server, ShutdownHandle};
