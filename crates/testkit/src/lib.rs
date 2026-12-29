//! Test support shared by the crates of this workspace. It is a
//! dev-dependency only: nothing that ships depends on it.

pub mod alloc;
pub mod fs;
pub mod mem;
pub mod parts;
pub mod proto;
pub mod tls;
mod wait;

pub use wait::wait_for;
