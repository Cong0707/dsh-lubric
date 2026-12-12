//! lubric-json：JSONL 解析的原生加速层。
//!
//! 三条路径用于分层测量：
//!   parse_borrowed_stats  借用式解析（零拷贝），只统计 -> 解析本身的极限
//!   parse_stats           拥有式解析（深拷贝）
//!   parse_lines           解析 + 构造成 JS 对象（napi 转换成本）
use napi::bindgen_prelude::Buffer;
use napi_derive::napi;
use simd_json::{BorrowedValue, OwnedValue};

/// 借用式解析：不拥有数据，只在栈上走一遍。测的是「解析」本身。
#[napi]
pub fn parse_borrowed_stats(buf: Buffer) -> Vec<u32> {
    let data = buf.as_ref();
    let mut lines: u32 = 0;
    let mut fields: u32 = 0;
    let mut scratch: Vec<u8> = Vec::with_capacity(64 * 1024);
    for line in data.split(|b| *b == b'\n') {
        if line.is_empty() {
            continue;
        }
        scratch.clear();
        scratch.extend_from_slice(line);
        if let Ok(v) = simd_json::to_borrowed_value(&mut scratch) {
            lines += 1;
            if let BorrowedValue::Object(m) = v {
                fields += m.len() as u32;
            }
        }
    }
    vec![lines, fields]
}

/// 拥有式解析：每行深拷贝成 OwnedValue。
#[napi]
pub fn parse_stats(buf: Buffer) -> Vec<u32> {
    let data = buf.as_ref();
    let mut lines: u32 = 0;
    let mut fields: u32 = 0;
    for line in data.split(|b| *b == b'\n') {
        if line.is_empty() {
            continue;
        }
        let mut owned = line.to_vec();
        if let Ok(v) = simd_json::to_owned_value(&mut owned) {
            lines += 1;
            if let OwnedValue::Object(m) = v {
                fields += m.len() as u32;
            }
        }
    }
    vec![lines, fields]
}

/// 解析 + 通过 napi 构造成 JS 对象。
#[napi]
pub fn parse_lines(buf: Buffer) -> Vec<serde_json::Value> {
    let data = buf.as_ref();
    let mut out: Vec<serde_json::Value> = Vec::new();
    for line in data.split(|b| *b == b'\n') {
        if line.is_empty() {
            continue;
        }
        let mut owned = line.to_vec();
        if let Ok(v) = simd_json::to_owned_value(&mut owned) {
            out.push(serde_json::to_value(OwnedValue::from(v)).unwrap_or(serde_json::Value::Null));
        }
    }
    out
}
