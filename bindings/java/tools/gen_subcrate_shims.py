#!/usr/bin/env python3
"""Generate one tiny probe cdylib per Daft subcrate -> native/shims-percrate/<crate>/src/lib.rs exporting nb_<crate>_probe.
Core data-plane crates are fully implemented in native/shims/core; probes prove per-crate .so packaging for all 77."""
import pathlib
B=pathlib.Path(__file__).resolve().parents[1]
SRC=B.parent/"daft-src/src"
crates=[d.name for base in [SRC,SRC/"common"] for d in sorted(base.iterdir()) if d.is_dir()]
def fn(n): return "nb_"+n.replace("-","_")+"_probe"
for c in crates:
    d=B/f"native/shims-percrate/{c}"; (d/"src").mkdir(parents=True,exist_ok=True)
    lib=f'nb_{c.replace(chr(45),"_")}'
    (d/"Cargo.toml").write_text(f'[package]\nname="{lib}"\nversion="0.1.0"\nedition="2021"\n[lib]\nname="{lib}"\ncrate-type=["cdylib"]\n[workspace]\n')
    (d/"src"/"lib.rs").write_text(f'use std::ffi::{{CString,c_char}};\n#[no_mangle] pub extern "C" fn {fn(c)}() -> *mut c_char {{ CString::new("{c} probe (per-crate .so; see docs/TRANSPILATION_CATALOG.md)").unwrap().into_raw() }}\n#[no_mangle] pub extern "C" fn nb_daft_version() -> *mut c_char {{ CString::new("daft-java {c} probe").unwrap().into_raw() }}\n')
print("generated",len(crates))
