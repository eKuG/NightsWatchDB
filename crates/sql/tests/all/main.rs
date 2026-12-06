//! Every integration test of the crate, in one binary: each test binary that links the SQL library is
//! 0.3 to 0.5 GB.

mod bounded;
mod catalog;
mod checks;
mod checks2;
mod checks3;
mod corpus;
mod engine;
mod exec;
mod functions;
mod hints;
mod readonly;
mod shapes;
mod support;
mod tables;
mod wire;
