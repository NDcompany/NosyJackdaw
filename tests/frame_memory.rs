//! Memory-boundedness test for streaming Common Crawl frame classification.

use std::alloc::{GlobalAlloc, Layout, System};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::sync::atomic::{AtomicUsize, Ordering};

use flate2::write::GzEncoder;
use flate2::Compression;
use nosyjackdaw::frame::classify::Rules;
use nosyjackdaw::frame::sources::common_crawl_source;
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
fn common_crawl_1m_lines_stays_under_100mb() {
    let dir = tempdir().unwrap();
    let gz_path = dir.path().join("vertices-1m.txt.gz");

    {
        let file = File::create(&gz_path).unwrap();
        let mut gz = BufWriter::new(GzEncoder::new(file, Compression::fast()));
        for i in 0..1_000_000_u64 {
            if i % 100 == 0 {
                writeln!(gz, "{i}\tcom.cafe-{i}").unwrap();
            } else {
                writeln!(gz, "{i}\torg.other-{i}").unwrap();
            }
        }
        gz.into_inner().unwrap().finish().unwrap();
    }

    let rules = Rules::from_toml(
        r#"
[filter]
tlds = ["com"]

[[rule]]
label = "restaurant"
patterns = ["cafe"]
"#,
    )
    .unwrap();

    let iter = common_crawl_source(&[gz_path], rules, None, None).unwrap();
    let mut matched = 0_u64;
    for entry_res in iter {
        let entry = entry_res.unwrap();
        assert_eq!(entry.label.as_deref(), Some("restaurant"));
        matched += 1;
    }
    assert_eq!(matched, 10_000);

    let peak_bytes = PEAK_BYTES.load(Ordering::Relaxed);
    let peak_mb = peak_bytes as f64 / (1024.0 * 1024.0);
    println!("Peak memory: {peak_mb:.2} MB ({peak_bytes} bytes)");
    assert!(
        peak_bytes < 100 * 1024 * 1024,
        "peak memory {peak_mb:.2} MB exceeded 100 MB"
    );
}
