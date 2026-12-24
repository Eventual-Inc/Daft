use std::ffi::{CString,c_char};
#[no_mangle] pub extern "C" fn nb_hashable_float_wrapper_probe() -> *mut c_char { CString::new("hashable-float-wrapper probe (per-crate .so; see docs/TRANSPILATION_CATALOG.md)").unwrap().into_raw() }
#[no_mangle] pub extern "C" fn nb_daft_version() -> *mut c_char { CString::new("daft-java hashable-float-wrapper probe").unwrap().into_raw() }
