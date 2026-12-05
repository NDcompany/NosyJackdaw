//! Crawl through the real ShoutingToad binary against a local fixture server on 127.0.0.1
//! (no live crawling). Skipped when the binary cannot be found.
#![cfg(feature = "shouting-toad")]

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use nosyjackdaw::crawl::{run_crawl, CrawlOptions};
use nosyjackdaw::frame::{write_frame, FrameEntry};
use nosyjackdaw::st::{find_binary, StCrawl};
use nosyjackdaw::store::dataset::{Dataset, Value};
use nosyjackdaw::store::html::HtmlStore;
use tempfile::TempDir;

fn binary() -> Option<PathBuf> {
    find_binary().or_else(|| {
        let name = if cfg!(windows) {
            "shouting-toad.exe"
        } else {
            "shouting-toad"
        };
        let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../st-agy/target/release")
            .join(name);
        p.is_file().then_some(p)
    })
}

fn page(title: &str, links: &str) -> String {
    format!("<html><head><title>{title}</title></head><body><h1>{title}</h1>{links}</body></html>")
}

#[test]
fn crawl_through_shoutingtoad_against_local_fixture() {
    let Some(bin) = binary() else {
        eprintln!("skipped: ShoutingToad binary not found (set SHOUTING_TOAD_BIN)");
        return;
    };

    let server = Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
    let port = server.server_addr().to_ip().unwrap().port();
    let stop = Arc::new(AtomicBool::new(false));
    let handle = {
        let (server, stop) = (server.clone(), stop.clone());
        thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                let Ok(Some(req)) = server.recv_timeout(Duration::from_millis(100)) else {
                    continue;
                };
                let body = match req.url() {
                    "/robots.txt" => "User-agent: *\nAllow: /\n".to_string(),
                    "/" => page(
                        "Home",
                        r#"<a href="/contact.html">Contact us</a> <a href="/about.html">About</a>"#,
                    ),
                    "/contact.html" => page("Contact", ""),
                    "/about.html" => page("About", ""),
                    _ => {
                        let _ = req.respond(tiny_http::Response::empty(404));
                        continue;
                    }
                };
                let ct = tiny_http::Header::from_bytes("Content-Type", "text/html").unwrap();
                let _ = req.respond(tiny_http::Response::from_string(body).with_header(ct));
            }
        })
    };

    let dir = TempDir::new().unwrap();
    let frame_dir = dir.path().join("frame");
    let host = format!("127.0.0.1:{port}");
    write_frame(
        vec![Ok(FrameEntry {
            host: host.clone(),
            label: None,
        })]
        .into_iter(),
        &frame_dir,
        "file",
    )
    .unwrap();

    let out_dir = dir.path().join("crawl");
    let html_root = dir.path().join("html");
    let backend = StCrawl::new(bin).with_scheme("http");
    let result = run_crawl(
        &backend,
        &frame_dir,
        &out_dir,
        &html_root,
        &CrawlOptions::new(3, 10),
        1_700_000_000,
    );
    stop.store(true, Ordering::SeqCst);
    handle.join().unwrap();
    let summary = result.unwrap();
    assert_eq!(summary.rows, 3);

    let rows: Vec<_> = Dataset::open(&out_dir)
        .unwrap()
        .rows()
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(rows[0][0], Value::Str(host.clone()));
    assert_eq!(rows[0][2], Value::Str("homepage".to_string()));
    assert_eq!(rows[1][2], Value::Str("key_page".to_string()));
    for row in &rows {
        assert_eq!(row[3], Value::Int(200));
        assert_eq!(row[5], Value::Str("ok".to_string()));
        let Value::Str(hash) = &row[4] else {
            panic!("page has no html hash");
        };
        let html = HtmlStore::new(&html_root).get(hash).unwrap();
        assert!(String::from_utf8_lossy(&html).contains("<h1>"));
    }
}
