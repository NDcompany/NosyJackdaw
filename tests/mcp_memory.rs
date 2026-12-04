//! Counting-allocator memory test for `sample_for_hand_checks` over 200,000 rows.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use nosyjackdaw::mcp::{handle_message, McpContext};
use nosyjackdaw::store::dataset::{ColType, Column, DatasetWriter, Schema, Value, WriterOptions};
use serde_json::{json, Value as JsonValue};
use tempfile::tempdir;

struct CountingAllocator;

static CURRENT_BYTES: AtomicUsize = AtomicUsize::new(0);
static PEAK_BYTES: AtomicUsize = AtomicUsize::new(0);

fn record_alloc(size: usize) {
    let prev = CURRENT_BYTES.fetch_add(size, Ordering::Relaxed);
    PEAK_BYTES.fetch_max(prev + size, Ordering::Relaxed);
}

fn record_dealloc(size: usize) {
    CURRENT_BYTES.fetch_sub(size, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout);
        record_dealloc(layout.size());
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new_ptr = System.realloc(ptr, layout, new_size);
        if !new_ptr.is_null() {
            if new_size >= layout.size() {
                record_alloc(new_size - layout.size());
            } else {
                record_dealloc(layout.size() - new_size);
            }
        }
        new_ptr
    }
}

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

#[test]
fn sample_for_hand_checks_200k_rows_stays_under_100mb() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let ds_dir = data_dir.join("big-study").join("dns");

    let schema = Schema {
        columns: vec![
            Column {
                name: "idx".to_string(),
                ty: ColType::Int,
                nullable: false,
            },
            Column {
                name: "host".to_string(),
                ty: ColType::Str,
                nullable: false,
            },
        ],
    };

    let mut writer = DatasetWriter::create(&ds_dir, schema, WriterOptions::default()).unwrap();
    for i in 0..200_000_i64 {
        writer
            .append(vec![
                Value::Int(i),
                Value::Str(format!("site-{i:06}.example.com")),
            ])
            .unwrap();
    }
    writer.finish().unwrap();

    let ctx = McpContext {
        jobs_dir: dir.path().join("jobs"),
        state_dir: dir.path().join("state"),
        data_dir,
        templates_dir: dir.path().join("templates"),
        reports_dir: dir.path().join("reports"),
    };

    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "sample_for_hand_checks",
            "arguments": {
                "job": "big-study",
                "stage": "dns",
                "n": 25,
                "seed": "mem-check"
            }
        }
    })
    .to_string();

    let resp_str = handle_message(&ctx, &req).unwrap();
    let resp: JsonValue = serde_json::from_str(&resp_str).unwrap();
    assert_eq!(resp["result"]["isError"], false);

    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let payload: JsonValue = serde_json::from_str(text).unwrap();
    let rows = payload["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 25);

    // Verify original row order is preserved.
    let mut prev_idx = -1_i64;
    for row in rows {
        let idx = row["idx"].as_i64().unwrap();
        assert!(idx > prev_idx);
        prev_idx = idx;
    }

    let peak_bytes = PEAK_BYTES.load(Ordering::Relaxed);
    let peak_mb = peak_bytes as f64 / (1024.0 * 1024.0);
    println!("Peak memory: {peak_mb:.2} MB ({peak_bytes} bytes)");
    assert!(
        peak_bytes < 100 * 1024 * 1024,
        "peak memory {peak_mb:.2} MB exceeded 100 MB"
    );
}
