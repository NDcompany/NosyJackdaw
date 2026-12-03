//! Memory-boundedness test for tailing large job log files.

use std::alloc::{GlobalAlloc, Layout, System};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::sync::atomic::{AtomicUsize, Ordering};

use nosyjackdaw::queue::tail_log;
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
fn tail_log_20mb_file_stays_under_10mb() {
    let dir = tempdir().unwrap();
    let log_path = dir.path().join("big-job.log");

    {
        let file = File::create(&log_path).unwrap();
        let mut writer = BufWriter::new(file);
        let pad = "x".repeat(80);
        // ~93 bytes per line * 230_000 lines ~= 21.4 MB.
        for i in 0..230_000_u32 {
            writeln!(writer, "line-{i:06}-{pad}").unwrap();
        }
        writer.flush().unwrap();
    }

    let size = std::fs::metadata(&log_path).unwrap().len();
    assert!(size > 20 * 1024 * 1024, "expected >20 MB, got {size}");

    let lines = tail_log(dir.path(), "big-job", 50).unwrap();
    assert_eq!(lines.len(), 50);
    assert!(lines[0].starts_with("line-229950-"));
    assert!(lines[49].starts_with("line-229999-"));

    let peak_bytes = PEAK_BYTES.load(Ordering::Relaxed);
    let peak_mb = peak_bytes as f64 / (1024.0 * 1024.0);
    println!("Peak memory: {peak_mb:.2} MB ({peak_bytes} bytes)");
    assert!(
        peak_bytes < 10 * 1024 * 1024,
        "peak memory {peak_mb:.2} MB exceeded 10 MB"
    );
}
