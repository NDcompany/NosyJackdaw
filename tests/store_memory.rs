//! Memory-boundedness test for streaming Parquet dataset write and read.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use nosyjackdaw::store::dataset::{
    ColType, Column, Dataset, DatasetWriter, Row, Schema, Value, WriterOptions,
};
use tempfile::tempdir;

struct CountingAllocator;

static CURRENT_BYTES: AtomicUsize = AtomicUsize::new(0);
static PEAK_BYTES: AtomicUsize = AtomicUsize::new(0);

fn record_alloc(size: usize) {
    let prev = CURRENT_BYTES.fetch_add(size, Ordering::Relaxed);
    let current = prev + size;
    PEAK_BYTES.fetch_max(current, Ordering::Relaxed);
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

fn pseudo_random_1kb(seed: u64) -> String {
    let mut state = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut out = String::with_capacity(1024);
    while out.len() < 1024 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let idx = (state & 0x3f) as u8;
        let ch = match idx {
            0..=25 => b'a' + idx,
            26..=51 => b'A' + (idx - 26),
            52..=61 => b'0' + (idx - 52),
            62 => b'-',
            _ => b'_',
        };
        out.push(ch as char);
    }
    out
}

#[test]
fn streaming_write_and_read_100k_rows_stays_under_200mb() {
    let dir = tempdir().unwrap();
    let schema = Schema {
        columns: vec![
            Column {
                name: "payload".to_string(),
                ty: ColType::Str,
                nullable: false,
            },
            Column {
                name: "seq".to_string(),
                ty: ColType::Int,
                nullable: false,
            },
            Column {
                name: "score".to_string(),
                ty: ColType::Float,
                nullable: false,
            },
            Column {
                name: "note".to_string(),
                ty: ColType::Str,
                nullable: true,
            },
        ],
    };

    let rows_iter = (0_i64..100_000).map(|i| -> Row {
        vec![
            Value::Str(pseudo_random_1kb(i as u64)),
            Value::Int(i),
            Value::Float(i as f64 * 0.25),
            if i % 5 == 0 {
                Value::Null
            } else {
                Value::Str("ok".to_string())
            },
        ]
    });

    let mut writer = DatasetWriter::create(dir.path(), schema, WriterOptions::default()).unwrap();
    for row in rows_iter {
        writer.append(row).unwrap();
    }
    let summary = writer.finish().unwrap();
    assert_eq!(summary.rows, 100_000);

    let ds = Dataset::open(dir.path()).unwrap();
    let mut count: u64 = 0;
    for row_res in ds.rows().unwrap() {
        let _row = row_res.unwrap();
        count += 1;
    }
    assert_eq!(count, 100_000);

    let peak_bytes = PEAK_BYTES.load(Ordering::Relaxed);
    let peak_mb = peak_bytes as f64 / (1024.0 * 1024.0);
    println!("Peak memory: {peak_mb:.2} MB ({peak_bytes} bytes)");
    assert!(
        peak_bytes < 200 * 1024 * 1024,
        "peak memory {peak_mb:.2} MB exceeded 200 MB"
    );
}
