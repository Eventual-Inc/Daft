use std::ffi::{CString,c_char};
#[no_mangle] pub extern "C" fn nb_file_formats_probe() -> *mut c_char { CString::new("file-formats probe (per-crate .so; see docs/TRANSPILATION_CATALOG.md)").unwrap().into_raw() }
#[no_mangle] pub extern "C" fn nb_daft_version() -> *mut c_char { CString::new("daft-java file-formats probe").unwrap().into_raw() }
