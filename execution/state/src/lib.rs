//! Shared Duro gRPC types and the worker's deadline-bounded storage client.
pub mod pb {
    tonic::include_proto!("duro.v1");
}

mod client;
mod errors;
mod operation;

#[cfg(feature = "stand")]
pub mod stand;

pub use client::{Client, healthy};
pub use errors::{classify, status};
pub use operation::{check_json, check_outcome};
pub use pb::ErrorCode as Error;
pub use pb::lookup_operation_request::Operation;

pub type Result<T> = std::result::Result<T, Error>;
pub const FRAME: usize = 4 << 20;
pub const MAX_JSON: usize = 64 << 10;
