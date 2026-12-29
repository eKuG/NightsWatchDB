//! The PostgreSQL wire front end, tested with a raw protocol client against an in-process server.
//! Every async test runs under its own time limit, so a property that stops holding fails the test
//! instead of hanging it.

mod access;
pub(crate) mod alloc;
mod cancel;
pub(crate) mod checks;
pub(crate) mod client;
mod corpus_wire;
mod extended;
pub(crate) mod fixtures;
mod shutdown;
mod simple;
mod startup;
mod streaming;
pub(crate) mod types_rt;
