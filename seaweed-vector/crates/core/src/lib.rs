//! Vector queries over the Lance tables the SeaweedFS namespace registers.
//!
//! A table bucket's rows carry a key column, a fixed-size float vector column,
//! and metadata columns. This crate resolves that layout and runs top-K over
//! the whole dataset: index-accelerated where an ANN index exists, exact where
//! it does not, always covering the fragments no index has reached yet.

pub mod coverage;
mod filter;
pub mod index;
pub mod indexed_filter;
pub mod maintenance;
pub mod query;
pub mod segments;
pub mod table;
pub mod text_search;
#[cfg(test)]
mod testing;
#[cfg(test)]
mod verify;

pub use coverage::IndexCoverage;
pub use query::{Hit, Query};
pub use table::VectorTable;
