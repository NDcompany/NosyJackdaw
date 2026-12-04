//! Memory-boundedness test for streaming 20,000 x 50 KB HTML pages through run_crawl.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use nosyjackdaw::crawl::{
    run_crawl, CapturedPage, CrawlBackend, CrawlError, CrawlOptions, SiteCapture,
};
use nosyjackdaw::frame::{write_frame, FrameEntry};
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

struct HeavyFakeBackend;

impl CrawlBackend for HeavyFakeBackend {
    fn fetch_site(&self, host: &str, opts: &CrawlOptions) -> Result<SiteCapture, CrawlError> {
        let pages = (0..opts.max_pages)
            .map(|i| {
                let fill = b'a' + ((i % 26) as u8);
                let html = vec![fill; 50 * 1024];
                CapturedPage {
                    url: format!("https://{host}/page-{i}"),
                    http_status: Some(200),
                    html: Some(html),
                    kind: if i == 0 {
                        "homepage".to_string()
                    } else {
                        "key_page".to_string()
                    },
                }
            })
            .collect();

        Ok(SiteCapture {
            host: host.to_string(),
            status: "ok".to_string(),
            pages,
        })
    }
}

#[test]
fn run_crawl_20k_pages_50kb_html_stays_under_100mb() {
    let dir = tempdir().unwrap();
    let frame_dir = dir.path().join("frame");
    let out_dir = dir.path().join("crawl");
    let html_root = dir.path().join("html");

    let entries = (0..4_000).map(|i| {
        Ok(FrameEntry {
            host: format!("site-{i}.example"),
            label: None,
        })
    });
    write_frame(entries, &frame_dir, "test").unwrap();

    PEAK_BYTES.store(CURRENT_BYTES.load(Ordering::Relaxed), Ordering::Relaxed);

    let opts = CrawlOptions::new(5, 20);
    let summary = run_crawl(
        &HeavyFakeBackend,
        &frame_dir,
        &out_dir,
        &html_root,
        &opts,
        1700,
    )
    .unwrap();
    assert_eq!(summary.rows, 20_000);

    let peak_mb = PEAK_BYTES.load(Ordering::Relaxed) as f64 / (1024.0 * 1024.0);
    assert!(
        peak_mb < 100.0,
        "peak allocated memory exceeded 100 MB: {peak_mb:.2} MB"
    );
}
