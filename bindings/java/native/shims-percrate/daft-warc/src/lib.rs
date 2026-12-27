use std::ffi::{CString,c_char};
#[no_mangle] pub extern "C" fn nb_daft_warc_probe() -> *mut c_char { CString::new("daft-warc probe (per-crate .so; see docs/TRANSPILATION_CATALOG.md)").unwrap().into_raw() }
#[no_mangle] pub extern "C" fn nb_daft_version() -> *mut c_char { CString::new("daft-java daft-warc probe").unwrap().into_raw() }
