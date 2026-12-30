// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::fmt;

#[derive(Debug)]
pub struct Error {
    pub code: i32,
    pub message: String,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

mod control_state_types;
mod feature_types;
#[path = "value_type_exports.rs"]
mod types;
pub use types::{
    ControlStateFolType, ControlStateHType, ControlStatePrecision, ControlStateWindow,
    CellMergeReceipt, ControlStateWindowUnit, FeatureFilter, FeatureFilterOp, FeaturePoint, FeatureWritePolicy, SequenceFeatureRow,
};

#[path = "client_options.rs"]
mod options;
pub use options::Options;

#[cfg(feature = "direct")]
mod direct_client;
#[cfg(feature = "direct")]
mod direct_client_matrixark_append;
#[cfg(feature = "direct")]
mod direct_client_matrixark_retrieve;
#[cfg(feature = "direct")]
mod direct_control_state;
#[cfg(feature = "direct")]
mod direct_features;
#[cfg(feature = "direct")]
mod direct_ffi;
#[cfg(feature = "direct")]
mod direct_ffi_capabilities;
#[cfg(feature = "direct")]
mod direct_ffi_core;
#[cfg(feature = "direct")]
mod direct_ffi_kv;
#[cfg(feature = "direct")]
mod direct_ffi_matrixark;
#[cfg(feature = "direct")]
mod direct_ffi_types;
#[cfg(feature = "direct")]
mod direct_hash;
#[cfg(feature = "direct")]
mod direct_helpers;
#[cfg(feature = "direct")]
#[cfg(feature = "direct")]
mod direct_key_value;
#[cfg(feature = "direct")]
mod direct_lifecycle;
#[cfg(feature = "direct")]
mod direct_matrixark_guard;
#[cfg(feature = "direct")]
mod direct_sequence_features;
#[cfg(feature = "direct")]
mod direct_set;
#[cfg(feature = "direct")]
pub use direct_client::Client;
#[cfg(feature = "direct")]
pub(crate) use direct_ffi::*;

#[cfg(feature = "proxy")]
mod proxy_client;
#[cfg(feature = "proxy")]
mod proxy_context;
#[cfg(feature = "proxy")]
mod proxy_control_state;
#[cfg(feature = "proxy")]
mod proxy_control_state_fol;
#[cfg(feature = "proxy")]
mod proxy_control_state_hash;
#[cfg(feature = "proxy")]
mod proxy_control_state_manager;
#[cfg(feature = "proxy")]
mod proxy_feature_aggregate;
#[cfg(feature = "proxy")]
mod proxy_features;
#[cfg(feature = "proxy")]
mod proxy_hash;
#[cfg(feature = "proxy")]
mod proxy_helpers;
#[cfg(feature = "proxy")]
#[cfg(feature = "proxy")]
mod proxy_key_value;
#[cfg(feature = "proxy")]
mod proxy_lifecycle;
#[cfg(feature = "proxy")]
mod proxy_sequence_features;
#[cfg(feature = "proxy")]
mod proxy_set;
#[cfg(feature = "proxy")]
mod proxy_transport;
#[cfg(feature = "proxy")]
pub use proxy_client::{ProxyClient, ProxyOptions};
#[cfg(feature = "proxy")]
pub use proxy_context::{
    ContextIngestRequest, ContextMessage, ContextRetrieveRequest, ContextScope,
};

#[cfg(feature = "direct")]
mod rust_c_abi_exports;
#[cfg(feature = "direct")]
mod rust_c_abi_helpers;
#[cfg(feature = "direct")]
mod rust_c_abi_matrixark_exports;

#[cfg(test)]
mod client_api_tests;

/// Counts allocations while the crate's own tests run.
///
/// Only compiled for `cfg(test)`, so a shipped build keeps the system allocator. The counters
/// are process-wide: a measurement that spawns a server thread counts that thread too, so the
/// decode measurements below run with no thread but their own.
#[cfg(test)]
pub(crate) mod alloc_count {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicU64, Ordering};

    pub(crate) static ALLOCS: AtomicU64 = AtomicU64::new(0);
    pub(crate) static BYTES: AtomicU64 = AtomicU64::new(0);

    pub(crate) struct Counting;

    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
            unsafe { System.alloc(layout) }
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) }
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
            unsafe { System.realloc(ptr, layout, new_size) }
        }
    }

    /// `(allocations, bytes)` made while `body` ran.
    pub(crate) fn measure<T>(body: impl FnOnce() -> T) -> (u64, u64) {
        let allocs = ALLOCS.load(Ordering::Relaxed);
        let bytes = BYTES.load(Ordering::Relaxed);
        let out = body();
        let after_allocs = ALLOCS.load(Ordering::Relaxed);
        let after_bytes = BYTES.load(Ordering::Relaxed);
        std::hint::black_box(out);
        (after_allocs - allocs, after_bytes - bytes)
    }
}

#[cfg(test)]
#[global_allocator]
static COUNTING_ALLOCATOR: alloc_count::Counting = alloc_count::Counting;
