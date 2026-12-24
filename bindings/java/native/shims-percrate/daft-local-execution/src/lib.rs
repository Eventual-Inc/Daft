use std::ffi::{CString,c_char};
#[no_mangle] pub extern "C" fn nb_daft_local_execution_probe() -> *mut c_char { CString::new("daft-local-execution probe (per-crate .so; see docs/TRANSPILATION_CATALOG.md)").unwrap().into_raw() }
#[no_mangle] pub extern "C" fn nb_daft_version() -> *mut c_char { CString::new("daft-java daft-local-execution probe").unwrap().into_raw() }
