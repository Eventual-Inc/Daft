use std::ffi::{CString,c_char};
#[no_mangle] pub extern "C" fn nb_daft_functions_binary_probe() -> *mut c_char { CString::new("daft-functions-binary probe (per-crate .so; see docs/TRANSPILATION_CATALOG.md)").unwrap().into_raw() }
#[no_mangle] pub extern "C" fn nb_daft_version() -> *mut c_char { CString::new("daft-java daft-functions-binary probe").unwrap().into_raw() }
