use std::ffi::{CString,c_char};
#[no_mangle] pub extern "C" fn nb_daft_dsl_probe() -> *mut c_char { CString::new("daft-dsl probe (per-crate .so; see docs/TRANSPILATION_CATALOG.md)").unwrap().into_raw() }
#[no_mangle] pub extern "C" fn nb_daft_version() -> *mut c_char { CString::new("daft-java daft-dsl probe").unwrap().into_raw() }
