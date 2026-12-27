use std::ffi::{CString,c_char};
#[no_mangle] pub extern "C" fn nb_resource_request_probe() -> *mut c_char { CString::new("resource-request probe (per-crate .so; see docs/TRANSPILATION_CATALOG.md)").unwrap().into_raw() }
#[no_mangle] pub extern "C" fn nb_daft_version() -> *mut c_char { CString::new("daft-java resource-request probe").unwrap().into_raw() }
