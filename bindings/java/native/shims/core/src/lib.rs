//! nb_daft_core C ABI shim: hand-mirrored from real Daft Rust crates
//! (daft-core / daft-schema / daft-dsl / daft-recordbatch / daft-micropartition /
//!  daft-csv / daft-io / daft-functions-utf8). One .so for the core data plane;
//! every other Daft sub-crate gets its own shim .so under native/shims/<crate>/.
#![allow(clippy::missing_safety_doc)]

use std::cell::RefCell;
use std::ffi::{CStr, CString};
use std::ops::{Add, Div, Mul, Rem, Sub};
use std::os::raw::{c_char, c_double, c_int, c_longlong, c_uchar, c_void};
use std::sync::Arc;

use daft_core::array::ops::DaftCompare;
use daft_core::prelude::*;
use daft_dsl::expr::bound_expr::BoundExpr;
use daft_dsl::{binary_op, resolved_col, Expr, ExprRef};
use daft_micropartition::MicroPartition;
use daft_recordbatch::RecordBatch;

thread_local! {
    static LAST_ERROR: RefCell<String> = RefCell::new(String::new());
}

fn set_err(msg: impl Into<String>) {
    LAST_ERROR.with(|e| *e.borrow_mut() = msg.into());
}

fn cstr_to_string(p: *const c_char) -> String {
    if p.is_null() {
        return String::new();
    }
    unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned()
}

fn to_cstring(s: &str) -> *mut c_char {
    CString::new(s).unwrap_or_else(|_| CString::new("").unwrap()).into_raw()
}

fn ret_series(s: Series) -> *mut c_void {
    Box::into_raw(Box::new(s)) as *mut c_void
}
fn ret_batch(b: RecordBatch) -> *mut c_void {
    Box::into_raw(Box::new(b)) as *mut c_void
}
fn ret_micro(m: MicroPartition) -> *mut c_void {
    Box::into_raw(Box::new(m)) as *mut c_void
}
fn ret_expr(e: ExprRef) -> *mut c_void {
    Box::into_raw(Box::new(e)) as *mut c_void
}

unsafe fn as_series<'a>(p: *mut c_void) -> &'a Series {
    &*(p as *const Series)
}
unsafe fn as_batch<'a>(p: *mut c_void) -> &'a RecordBatch {
    &*(p as *const RecordBatch)
}
unsafe fn as_micro<'a>(p: *mut c_void) -> &'a MicroPartition {
    &*(p as *const MicroPartition)
}
unsafe fn as_expr<'a>(p: *mut c_void) -> &'a ExprRef {
    &*(p as *const ExprRef)
}

fn parse_dtype(s: &str) -> Option<DataType> {
    Some(match s {
        "Null" => DataType::Null,
        "Boolean" => DataType::Boolean,
        "Int8" => DataType::Int8,
        "Int16" => DataType::Int16,
        "Int32" => DataType::Int32,
        "Int64" => DataType::Int64,
        "UInt8" => DataType::UInt8,
        "UInt16" => DataType::UInt16,
        "UInt32" => DataType::UInt32,
        "UInt64" => DataType::UInt64,
        "Float16" => DataType::Float16,
        "Float32" => DataType::Float32,
        "Float64" => DataType::Float64,
        "Utf8" => DataType::Utf8,
        "Binary" => DataType::Binary,
        "Date" => DataType::Date,
        _ => return None,
    })
}

fn schema_json(schema: &Schema) -> String {
    schema
        .fields()
        .iter()
        .map(|f| format!("{}:{}", f.name, f.dtype))
        .collect::<Vec<_>>()
        .join(",")
}

// ---------------------------------------------------------------- version
#[no_mangle]
pub extern "C" fn nb_daft_version() -> *mut c_char {
    to_cstring(concat!("daft-java-core ", env!("CARGO_PKG_VERSION"), " (transpiled from Eventual-Inc/Daft)"))
}

#[no_mangle]
pub extern "C" fn nb_daft_last_error() -> *mut c_char {
    LAST_ERROR.with(|e| to_cstring(&e.borrow()))
}

#[no_mangle]
pub extern "C" fn nb_daft_free_string(p: *mut c_char) {
    if !p.is_null() {
        unsafe { drop(CString::from_raw(p)) };
    }
}

/// Probe symbol present in every per-subcrate .so (tools/gen_subprojects.py).
#[no_mangle]
pub extern "C" fn nb_daft_core_probe() -> *mut c_char {
    to_cstring("nb_daft_core:daft-core+daft-schema+daft-dsl+daft-recordbatch+daft-micropartition+daft-csv+daft-io+daft-functions-utf8")
}

// ---------------------------------------------------------------- Series constructors
#[no_mangle]
pub extern "C" fn nb_daft_series_new_i64(name: *const c_char, data: *const i64, n: c_int) -> *mut c_void {
    let name = cstr_to_string(name);
    let v: Vec<i64> = if data.is_null() || n <= 0 { vec![] } else { unsafe { std::slice::from_raw_parts(data, n as usize) }.to_vec() };
    ret_series(Int64Array::from_vec(&name, v).into_series())
}

#[no_mangle]
pub extern "C" fn nb_daft_series_new_u64(name: *const c_char, data: *const u64, n: c_int) -> *mut c_void {
    let name = cstr_to_string(name);
    let v: Vec<u64> = if data.is_null() || n <= 0 { vec![] } else { unsafe { std::slice::from_raw_parts(data, n as usize) }.to_vec() };
    ret_series(UInt64Array::from_vec(&name, v).into_series())
}

#[no_mangle]
pub extern "C" fn nb_daft_series_new_f64(name: *const c_char, data: *const c_double, n: c_int) -> *mut c_void {
    let name = cstr_to_string(name);
    let v: Vec<f64> = if data.is_null() || n <= 0 { vec![] } else { unsafe { std::slice::from_raw_parts(data, n as usize) }.to_vec() };
    ret_series(Float64Array::from_vec(&name, v).into_series())
}

#[no_mangle]
pub extern "C" fn nb_daft_series_new_bool(name: *const c_char, data: *const c_int, n: c_int) -> *mut c_void {
    let name = cstr_to_string(name);
    let v: Vec<bool> = if data.is_null() || n <= 0 {
        vec![]
    } else {
        unsafe { std::slice::from_raw_parts(data, n as usize) }.iter().map(|&x| x != 0).collect()
    };
    ret_series(BooleanArray::from_vec(&name, v).into_series())
}

#[no_mangle]
pub extern "C" fn nb_daft_series_new_utf8(name: *const c_char, joined: *const c_char) -> *mut c_void {
    let name = cstr_to_string(name);
    let joined = cstr_to_string(joined);
    let parts: Vec<String> = if joined.is_empty() {
        vec![]
    } else {
        joined.split('\u{1f}').map(|s| s.to_string()).collect()
    };
    ret_series(Utf8Array::from_slice(&name, &parts).into_series())
}

#[no_mangle]
pub extern "C" fn nb_daft_series_delete(p: *mut c_void) {
    if !p.is_null() {
        unsafe { drop(Box::from_raw(p as *mut Series)) };
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_len(p: *mut c_void) -> c_int {
    if p.is_null() { set_err("null series"); return -1; }
    unsafe { as_series(p).len() as c_int }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_name(p: *mut c_void) -> *mut c_char {
    if p.is_null() { set_err("null series"); return to_cstring(""); }
    to_cstring(unsafe { as_series(p).name() })
}

#[no_mangle]
pub extern "C" fn nb_daft_series_dtype(p: *mut c_void) -> *mut c_char {
    if p.is_null() { set_err("null series"); return to_cstring(""); }
    to_cstring(&format!("{}", unsafe { as_series(p).data_type() }))
}

#[no_mangle]
pub extern "C" fn nb_daft_series_rename(p: *mut c_void, name: *const c_char) -> *mut c_void {
    if p.is_null() { set_err("null series"); return std::ptr::null_mut(); }
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
        as_series(p).rename(cstr_to_string(name))
    })) {
        Ok(s) => ret_series(s),
        Err(_) => { set_err("rename panicked"); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_cast(p: *mut c_void, dtype: *const c_char) -> *mut c_void {
    if p.is_null() { set_err("null series"); return std::ptr::null_mut(); }
    let dt = match parse_dtype(&cstr_to_string(dtype)) {
        Some(d) => d,
        None => { set_err("unknown dtype"); return std::ptr::null_mut(); }
    };
    match unsafe { as_series(p).cast(&dt) } {
        Ok(s) => ret_series(s),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_utf8_length_bytes(p: *mut c_void) -> *mut c_void {
    if p.is_null() { set_err("null series"); return std::ptr::null_mut(); }
    let s = unsafe { as_series(p) };
    match s.utf8() {
        Ok(arr) => {
            let v: Vec<u64> = arr.iter().map(|o| o.map(|x| x.len() as u64).unwrap_or(0)).collect();
            ret_series(UInt64Array::from_vec(s.name(), v).into_series())
        }
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

// ---------------------------------------------------------------- Series extraction (copy-out)
#[no_mangle]
pub extern "C" fn nb_daft_series_i64_copy(p: *mut c_void, out: *mut i64, cap: c_int) -> c_int {
    if p.is_null() || out.is_null() { set_err("null arg"); return -1; }
    match unsafe { as_series(p).i64() } {
        Ok(arr) => {
            let mut n = 0;
            for v in arr.iter() {
                if n >= cap { break; }
                unsafe { *out.add(n as usize) = v.unwrap_or(0) };
                n += 1;
            }
            n
        }
        Err(e) => { set_err(format!("{e}")); -1 }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_u64_copy(p: *mut c_void, out: *mut u64, cap: c_int) -> c_int {
    if p.is_null() || out.is_null() { set_err("null arg"); return -1; }
    match unsafe { as_series(p).u64() } {
        Ok(arr) => {
            let mut n = 0;
            for v in arr.iter() {
                if n >= cap { break; }
                unsafe { *out.add(n as usize) = v.unwrap_or(0) };
                n += 1;
            }
            n
        }
        Err(e) => { set_err(format!("{e}")); -1 }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_f64_copy(p: *mut c_void, out: *mut c_double, cap: c_int) -> c_int {
    if p.is_null() || out.is_null() { set_err("null arg"); return -1; }
    match unsafe { as_series(p).f64() } {
        Ok(arr) => {
            let mut n = 0;
            for v in arr.iter() {
                if n >= cap { break; }
                unsafe { *out.add(n as usize) = v.unwrap_or(0.0) };
                n += 1;
            }
            n
        }
        Err(e) => { set_err(format!("{e}")); -1 }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_bool_copy(p: *mut c_void, out: *mut c_int, cap: c_int) -> c_int {
    if p.is_null() || out.is_null() { set_err("null arg"); return -1; }
    match unsafe { as_series(p).bool() } {
        Ok(arr) => {
            let mut n = 0;
            for v in arr.iter() {
                if n >= cap { break; }
                unsafe { *out.add(n as usize) = if v.unwrap_or(false) { 1 } else { 0 } };
                n += 1;
            }
            n
        }
        Err(e) => { set_err(format!("{e}")); -1 }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_utf8_join(p: *mut c_void) -> *mut c_char {
    if p.is_null() { set_err("null series"); return to_cstring(""); }
    match unsafe { as_series(p).utf8() } {
        Ok(arr) => {
            let parts: Vec<String> = arr.iter().map(|o| o.unwrap_or("~NULL~").to_string()).collect();
            to_cstring(&parts.join("\u{1f}"))
        }
        Err(e) => { set_err(format!("{e}")); to_cstring("") }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_first_i64(p: *mut c_void, out: *mut i64) -> c_int {
    if p.is_null() || out.is_null() { return -1; }
    match unsafe { as_series(p).cast(&DataType::Int64) } {
        Ok(s) => match s.i64() {
            Ok(a) => { if let Some(Some(v)) = a.iter().next() { unsafe { *out = v }; 0 } else { -1 } }
            Err(e) => { set_err(format!("{e}")); -1 }
        },
        Err(e) => { set_err(format!("{e}")); -1 }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_first_f64(p: *mut c_void, out: *mut c_double) -> c_int {
    if p.is_null() || out.is_null() { return -1; }
    match unsafe { as_series(p).cast(&DataType::Float64) } {
        Ok(s) => match s.f64() {
            Ok(a) => { if let Some(Some(v)) = a.iter().next() { unsafe { *out = v }; 0 } else { -1 } }
            Err(e) => { set_err(format!("{e}")); -1 }
        },
        Err(e) => { set_err(format!("{e}")); -1 }
    }
}

// ---------------------------------------------------------------- Series agg / binary
fn agg_series(p: *mut c_void, kind: &str) -> *mut c_void {
    if p.is_null() { set_err("null series"); return std::ptr::null_mut(); }
    let s = unsafe { as_series(p) };
    let r = match kind {
        "sum" => s.sum(None),
        "mean" => s.mean(None),
        "min" => s.min(None),
        "max" => s.max(None),
        "count" => s.count(None, CountMode::Valid),
        _ => { set_err("unknown agg"); return std::ptr::null_mut(); }
    };
    match r {
        Ok(v) => ret_series(v),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_sum(p: *mut c_void) -> *mut c_void { agg_series(p, "sum") }
#[no_mangle]
pub extern "C" fn nb_daft_series_mean(p: *mut c_void) -> *mut c_void { agg_series(p, "mean") }
#[no_mangle]
pub extern "C" fn nb_daft_series_min(p: *mut c_void) -> *mut c_void { agg_series(p, "min") }
#[no_mangle]
pub extern "C" fn nb_daft_series_max(p: *mut c_void) -> *mut c_void { agg_series(p, "max") }
#[no_mangle]
pub extern "C" fn nb_daft_series_count(p: *mut c_void) -> *mut c_void { agg_series(p, "count") }

#[no_mangle]
pub extern "C" fn nb_daft_series_binary(p: *mut c_void, q: *mut c_void, op: *const c_char) -> *mut c_void {
    if p.is_null() || q.is_null() { set_err("null series"); return std::ptr::null_mut(); }
    let (a, b) = (unsafe { as_series(p) }, unsafe { as_series(q) });
    let op_s = cstr_to_string(op);
    let r = match op_s.as_str() {
        "+" => Add::add(a, b),
        "-" => Sub::sub(a, b),
        "*" => Mul::mul(a, b),
        "/" => Div::div(a, b),
        "%" => Rem::rem(a, b),
        "==" => DaftCompare::equal(a, b).map(|x| x.into_series()),
        "!=" => DaftCompare::not_equal(a, b).map(|x| x.into_series()),
        ">" => DaftCompare::gt(a, b).map(|x| x.into_series()),
        ">=" => DaftCompare::gte(a, b).map(|x| x.into_series()),
        "<" => DaftCompare::lt(a, b).map(|x| x.into_series()),
        "<=" => DaftCompare::lte(a, b).map(|x| x.into_series()),
        _ => { set_err("unknown binary op"); return std::ptr::null_mut(); }
    };
    match r {
        Ok(v) => ret_series(v),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_argsort(p: *mut c_void, descending: c_int, nulls_first: c_int, out: *mut u64, cap: c_int) -> c_int {
    if p.is_null() || out.is_null() { set_err("null arg"); return -1; }
    match unsafe { as_series(p).argsort(descending != 0, nulls_first != 0) } {
        Ok(arr) => {
            let mut n = 0;
            for v in arr.iter() {
                if n >= cap { break; }
                unsafe { *out.add(n as usize) = v.unwrap_or(0) };
                n += 1;
            }
            n
        }
        Err(e) => { set_err(format!("{e}")); -1 }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_take(p: *mut c_void, idx: *const u64, n: c_int) -> *mut c_void {
    if p.is_null() || idx.is_null() { set_err("null arg"); return std::ptr::null_mut(); }
    let v: Vec<u64> = unsafe { std::slice::from_raw_parts(idx, n.max(0) as usize) }.to_vec();
    let indices = UInt64Array::from_vec("idx", v);
    match unsafe { as_series(p).take(&indices) } {
        Ok(s) => ret_series(s),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_series_concat(a: *mut c_void, b: *mut c_void) -> *mut c_void {
    if a.is_null() || b.is_null() { set_err("null series"); return std::ptr::null_mut(); }
    let va = unsafe { (*as_series(a)).clone() };
    let vb = unsafe { (*as_series(b)).clone() };
    match Series::concat(&[&va, &vb]) {
        Ok(s) => ret_series(s),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

// ---------------------------------------------------------------- Expr
#[no_mangle]
pub extern "C" fn nb_daft_expr_col(name: *const c_char) -> *mut c_void {
    ret_expr(resolved_col(cstr_to_string(name)))
}

#[no_mangle]
pub extern "C" fn nb_daft_expr_lit_i64(v: c_longlong) -> *mut c_void {
    let e: ExprRef = Arc::new(Expr::Literal(Literal::Int64(v as i64)));
    ret_expr(e)
}

#[no_mangle]
pub extern "C" fn nb_daft_expr_lit_f64(v: c_double) -> *mut c_void {
    let e: ExprRef = Arc::new(Expr::Literal(Literal::Float64(v)));
    ret_expr(e)
}

#[no_mangle]
pub extern "C" fn nb_daft_expr_lit_utf8(s: *const c_char) -> *mut c_void {
    let e: ExprRef = Arc::new(Expr::Literal(Literal::Utf8(cstr_to_string(s))));
    ret_expr(e)
}

#[no_mangle]
pub extern "C" fn nb_daft_expr_lit_bool(v: c_int) -> *mut c_void {
    let e: ExprRef = Arc::new(Expr::Literal(Literal::Boolean(v != 0)));
    ret_expr(e)
}

#[no_mangle]
pub extern "C" fn nb_daft_expr_binary(left: *mut c_void, op: *const c_char, right: *mut c_void) -> *mut c_void {
    if left.is_null() || right.is_null() { set_err("null expr"); return std::ptr::null_mut(); }
    let op_s = cstr_to_string(op);
    let operator: Operator = match op_s.parse() {
        Ok(o) => o,
        Err(e) => { set_err(format!("{e}")); return std::ptr::null_mut(); }
    };
    let l = unsafe { (*as_expr(left)).clone() };
    let r = unsafe { (*as_expr(right)).clone() };
    ret_expr(binary_op(operator, l, r))
}

#[no_mangle]
pub extern "C" fn nb_daft_expr_alias(p: *mut c_void, name: *const c_char) -> *mut c_void {
    if p.is_null() { set_err("null expr"); return std::ptr::null_mut(); }
    let e = unsafe { (*as_expr(p)).clone() };
    ret_expr(e.alias(cstr_to_string(name)))
}

#[no_mangle]
pub extern "C" fn nb_daft_expr_utf8_length_bytes(p: *mut c_void) -> *mut c_void {
    if p.is_null() { set_err("null expr"); return std::ptr::null_mut(); }
    let e = unsafe { (*as_expr(p)).clone() };
    ret_expr(daft_functions_utf8::utf8_length_bytes(e))
}

#[no_mangle]
pub extern "C" fn nb_daft_expr_to_string(p: *mut c_void) -> *mut c_char {
    if p.is_null() { return to_cstring(""); }
    to_cstring(&format!("{}", unsafe { as_expr(p) }))
}

#[no_mangle]
pub extern "C" fn nb_daft_expr_delete(p: *mut c_void) {
    if !p.is_null() {
        unsafe { drop(Box::from_raw(p as *mut ExprRef)) };
    }
}

// ---------------------------------------------------------------- RecordBatch
#[no_mangle]
pub extern "C" fn nb_daft_batch_from_series(series: *const *mut c_void, n: c_int) -> *mut c_void {
    if series.is_null() || n <= 0 { set_err("no columns"); return std::ptr::null_mut(); }
    let cols: Vec<Series> = unsafe { std::slice::from_raw_parts(series, n as usize) }
        .iter()
        .map(|&p| unsafe { (*as_series(p)).clone() })
        .collect();
    match RecordBatch::from_nonempty_columns(cols) {
        Ok(b) => ret_batch(b),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_delete(p: *mut c_void) {
    if !p.is_null() {
        unsafe { drop(Box::from_raw(p as *mut RecordBatch)) };
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_len(p: *mut c_void) -> c_int {
    if p.is_null() { set_err("null batch"); return -1; }
    unsafe { as_batch(p).len() as c_int }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_num_columns(p: *mut c_void) -> c_int {
    if p.is_null() { set_err("null batch"); return -1; }
    unsafe { as_batch(p).num_columns() as c_int }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_schema_json(p: *mut c_void) -> *mut c_char {
    if p.is_null() { return to_cstring(""); }
    to_cstring(&schema_json(unsafe { &as_batch(p).schema }))
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_column(p: *mut c_void, idx: c_int) -> *mut c_void {
    if p.is_null() || idx < 0 { set_err("bad args"); return std::ptr::null_mut(); }
    let b = unsafe { as_batch(p) };
    if idx as usize >= b.num_columns() { set_err("column index"); return std::ptr::null_mut(); }
    ret_series(b.get_column(idx as usize).clone())
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_head(p: *mut c_void, n: c_int) -> *mut c_void {
    if p.is_null() { set_err("null batch"); return std::ptr::null_mut(); }
    match unsafe { as_batch(p).head(n.max(0) as usize) } {
        Ok(b) => ret_batch(b),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_slice(p: *mut c_void, start: c_int, end: c_int) -> *mut c_void {
    if p.is_null() { set_err("null batch"); return std::ptr::null_mut(); }
    match unsafe { as_batch(p).slice(start.max(0) as usize, end.max(0) as usize) } {
        Ok(b) => ret_batch(b),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_take(p: *mut c_void, idx: *const u64, n: c_int) -> *mut c_void {
    if p.is_null() || idx.is_null() { set_err("null arg"); return std::ptr::null_mut(); }
    if n <= 0 { set_err("empty idx"); return std::ptr::null_mut(); }
    let v: Vec<u64> = unsafe { std::slice::from_raw_parts(idx, n as usize) }.to_vec();
    let indices = UInt64Array::from_vec("idx", v);
    match unsafe { as_batch(p).take(&indices) } {
        Ok(b) => ret_batch(b),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_concat(a: *mut c_void, b: *mut c_void) -> *mut c_void {
    if a.is_null() || b.is_null() { set_err("null batch"); return std::ptr::null_mut(); }
    let va = unsafe { (*as_batch(a)).clone() };
    let vb = unsafe { (*as_batch(b)).clone() };
    match RecordBatch::concat(vec![va, vb]) {
        Ok(x) => ret_batch(x),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_eval(p: *mut c_void, expr: *mut c_void) -> *mut c_void {
    if p.is_null() || expr.is_null() { set_err("null arg"); return std::ptr::null_mut(); }
    let b = unsafe { as_batch(p) };
    let e = unsafe { (*as_expr(expr)).clone() };
    let bound = match BoundExpr::try_new(e, &b.schema) {
        Ok(x) => x,
        Err(err) => { set_err(format!("{err}")); return std::ptr::null_mut(); }
    };
    match b.eval_expression(&bound) {
        Ok(s) => ret_series(s),
        Err(err) => { set_err(format!("{err}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_filter(p: *mut c_void, expr: *mut c_void) -> *mut c_void {
    if p.is_null() || expr.is_null() { set_err("null arg"); return std::ptr::null_mut(); }
    let b = unsafe { as_batch(p) };
    let e = unsafe { (*as_expr(expr)).clone() };
    let bound = match BoundExpr::try_new(e, &b.schema) {
        Ok(x) => x,
        Err(err) => { set_err(format!("{err}")); return std::ptr::null_mut(); }
    };
    match b.filter(&[bound]) {
        Ok(x) => ret_batch(x),
        Err(err) => { set_err(format!("{err}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_mask_filter(p: *mut c_void, mask: *mut c_void) -> *mut c_void {
    if p.is_null() || mask.is_null() { set_err("null arg"); return std::ptr::null_mut(); }
    match unsafe { as_batch(p).mask_filter(as_series(mask)) } {
        Ok(x) => ret_batch(x),
        Err(err) => { set_err(format!("{err}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_sample(p: *mut c_void, num: c_int, seed: c_longlong) -> *mut c_void {
    if p.is_null() { set_err("null batch"); return std::ptr::null_mut(); }
    match unsafe { as_batch(p).sample(num.max(0) as usize, false, Some(seed as u64)) } {
        Ok(x) => ret_batch(x),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_size_bytes(p: *mut c_void) -> c_longlong {
    if p.is_null() { return -1; }
    unsafe { as_batch(p).size_bytes() as c_longlong }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_to_ipc(p: *mut c_void, out_len: *mut c_int) -> *mut c_uchar {
    if p.is_null() || out_len.is_null() { set_err("null arg"); return std::ptr::null_mut(); }
    match unsafe { as_batch(p).to_ipc_stream() } {
        Ok(bytes) => {
            unsafe { *out_len = bytes.len() as c_int };
            let mut boxed = bytes.into_boxed_slice();
            let ptr = boxed.as_mut_ptr();
            std::mem::forget(boxed);
            ptr
        }
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_free_bytes(p: *mut c_uchar, n: c_int) {
    if !p.is_null() && n > 0 {
        unsafe { drop(Box::from_raw(std::slice::from_raw_parts_mut(p, n as usize))) };
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_from_ipc(data: *const c_uchar, n: c_int) -> *mut c_void {
    if data.is_null() || n <= 0 { set_err("null ipc"); return std::ptr::null_mut(); }
    let bytes = unsafe { std::slice::from_raw_parts(data, n as usize) };
    match RecordBatch::from_ipc_stream(bytes) {
        Ok(b) => ret_batch(b),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_batch_read_csv(path: *const c_char) -> *mut c_void {
    let path = cstr_to_string(path);
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let client = daft_io::get_io_client(false, Arc::new(daft_io::IOConfig::default()))?;
        daft_csv::read_csv(&path, None, None, None, client, None, false, None)
    })) {
        Ok(Ok(b)) => ret_batch(b),
        Ok(Err(e)) => { set_err(format!("{e}")); std::ptr::null_mut() }
        Err(_) => { set_err("read_csv panicked"); std::ptr::null_mut() }
    }
}

// ---------------------------------------------------------------- MicroPartition
#[no_mangle]
pub extern "C" fn nb_daft_micro_from_batch(batch: *mut c_void) -> *mut c_void {
    if batch.is_null() { set_err("null batch"); return std::ptr::null_mut(); }
    let b = unsafe { (*as_batch(batch)).clone() };
    let schema = b.schema.clone();
    let m = MicroPartition::new_loaded(schema, Arc::new(vec![b]), None);
    ret_micro(m)
}

#[no_mangle]
pub extern "C" fn nb_daft_micro_delete(p: *mut c_void) {
    if !p.is_null() {
        unsafe { drop(Box::from_raw(p as *mut MicroPartition)) };
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_micro_len(p: *mut c_void) -> c_int {
    if p.is_null() { return -1; }
    unsafe { as_micro(p).len() as c_int }
}

#[no_mangle]
pub extern "C" fn nb_daft_micro_num_batches(p: *mut c_void) -> c_int {
    if p.is_null() { return -1; }
    unsafe { as_micro(p).record_batches().len() as c_int }
}

#[no_mangle]
pub extern "C" fn nb_daft_micro_schema_json(p: *mut c_void) -> *mut c_char {
    if p.is_null() { return to_cstring(""); }
    let schema_ref = unsafe { as_micro(p).schema() };
    to_cstring(&schema_json(&schema_ref))
}

#[no_mangle]
pub extern "C" fn nb_daft_micro_batch(p: *mut c_void, idx: c_int) -> *mut c_void {
    if p.is_null() || idx < 0 { set_err("bad args"); return std::ptr::null_mut(); }
    let m = unsafe { as_micro(p) };
    let batches = m.record_batches();
    if idx as usize >= batches.len() { set_err("batch index"); return std::ptr::null_mut(); }
    ret_batch(batches[idx as usize].clone())
}

#[no_mangle]
pub extern "C" fn nb_daft_micro_concat_or_get(p: *mut c_void) -> *mut c_void {
    if p.is_null() { set_err("null micro"); return std::ptr::null_mut(); }
    match unsafe { as_micro(p).concat_or_get() } {
        Ok(Some(b)) => ret_batch(b),
        Ok(None) => std::ptr::null_mut(),
        Err(e) => { set_err(format!("{e}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "C" fn nb_daft_micro_read_csv(path: *const c_char) -> *mut c_void {
    let path = cstr_to_string(path);
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let client = daft_io::get_io_client(false, Arc::new(daft_io::IOConfig::default()))?;
        daft_csv::read_csv(&path, None, None, None, client, None, false, None)
    })) {
        Ok(Ok(b)) => {
            let schema = b.schema.clone();
            ret_micro(MicroPartition::new_loaded(schema, Arc::new(vec![b]), None))
        }
        Ok(Err(e)) => { set_err(format!("{e}")); std::ptr::null_mut() }
        Err(_) => { set_err("read_csv panicked"); std::ptr::null_mut() }
    }
}
