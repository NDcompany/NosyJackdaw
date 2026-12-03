//! Memory-boundedness test for streaming CSV report building.

use std::alloc::{GlobalAlloc, Layout, System};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::sync::atomic::{AtomicUsize, Ordering};

use nosyjackdaw::report::build_report;
use nosyjackdaw::report::spec::ReportSpec;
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

#[test]
fn report_build_300k_csv_stays_under_50mb_peak() {
    let dir = tempdir().unwrap();
    let analysis_dir = dir.path().join("analysis");
    let out_dir = dir.path().join("out");
    fs::create_dir_all(&analysis_dir).unwrap();

    let csv_path = analysis_dir.join("large-study.csv");
    {
        let mut w = BufWriter::new(File::create(&csv_path).unwrap());
        writeln!(w, "host,count,note").unwrap();
        for i in 0..300_000_u64 {
            writeln!(
                w,
                "site-{i}.example,{},\"row payload with some extra text {}\"",
                (i % 100) + 1,
                i
            )
            .unwrap();
        }
        w.flush().unwrap();
    }

    let spec = ReportSpec::from_toml(
        r#"
title = "Large CSV memory test"
[[section]]
heading = "Top hosts"
query = "large-study"
chart = "bar"
label_col = "host"
value_col = "count"
max_rows = 20
"#,
    )
    .unwrap();

    let summary = build_report(&spec, &analysis_dir, &out_dir).unwrap();
    assert_eq!(summary.sections, 1);
    assert!(out_dir.join("report.html").is_file());
    assert!(out_dir.join("summary.txt").is_file());

    let peak_bytes = PEAK_BYTES.load(Ordering::Relaxed);
    let peak_mb = peak_bytes as f64 / (1024.0 * 1024.0);
    println!("Peak memory: {peak_mb:.2} MB ({peak_bytes} bytes)");
    assert!(
        peak_bytes < 50 * 1024 * 1024,
        "peak memory {peak_mb:.2} MB exceeded 50 MB"
    );
}
