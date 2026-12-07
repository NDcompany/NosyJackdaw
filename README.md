<p align="center"><img src="assets/logo/logo-256.png" alt="NosyJackdaw: an engraved jackdaw on orange" width="160" height="160"></p>

# NosyJackdaw

A free, open-source (AGPL-3.0) engine for studying thousands of websites at once. You describe a study as a job file: which sites, which checks, how often. NosyJackdaw collects the data once, on one machine with little memory, stores it as Parquet and lets you ask as many questions of it as you like with SQL, from the command line, a desktop app or an AI agent over MCP.

It is built by N&D Co. and is the sister tool of [ShoutingToad](https://github.com/NDcompany/ShoutingToad), our open-source SEO spider, which it uses as its crawler.

**Status: early development, no release yet.** Build it from source (below). Expect the job format and CLI to change before 1.0.

## What a study can collect

| Stage | What it records |
|---|---|
| `frame` | The list of sites to study: from a file, from a past job's results, or sampled from the Common Crawl host graph with simple rules |
| `dns` | SPF, DMARC, MX, NS and A records, with a concurrency limit, a rate limit and a cache |
| `tls` | Certificate issuer, validity dates, names and protocol, one handshake per host |
| `crawl` | Homepages and key inner pages, through ShoutingToad, HTML kept in a compressed store |
| `history` | Past captures of each site from the Wayback Machine, through ShoutingToad (experimental: not yet tested against the live archive) |

Then:

- `analyze` runs SQL over the collected datasets with embedded DuckDB. Queries are read-only and a study file can hold many of them.
- `report` turns a study's results into HTML with SVG charts, CSV files and a plain-text summary.
- `queue` runs jobs on a schedule: one heavy job and one Common Crawl reader at a time, a thermal guard that pauses work when the machine runs hot, pause, resume and stop controls, per-job logs, and systemd unit files for unattended Linux machines. Every stage resumes after a crash.
- `mcp` serves 13 tools over the Model Context Protocol (stdio, or HTTP on localhost with a bearer token), so an AI agent can list jobs, check the queue, preview frames, run analyses and build reports.
- A desktop app (egui) for the same jobs and queue.

Robots.txt is always obeyed and cannot be switched off.

## A job file

```toml
id = "email-security-2026-12"
owner = "N&D Co."
question = "How many small business sites publish SPF and DMARC?"
resource_class = "light"
uses_common_crawl = false
retention_days = 730
stages = ["frame", "dns"]
checks = ["spf", "dmarc"]

[frame]
source = "file"
path = "frames/sample.txt"
limit = 10000

[schedule]
every = "monthly"
start = "2027-03-01"

[output]
dir = "results/email-security"
formats = ["parquet", "html"]
```

## Build and run

You need Rust (stable). The first build compiles DuckDB and takes a while.

```sh
cargo build --release                                      # the nosyjackdaw CLI
cargo build --release --features gui --bin nosyjackdaw-app # the desktop app

nosyjackdaw job validate jobs/email-security.toml
nosyjackdaw frame build jobs/email-security.toml --data-dir data
nosyjackdaw dns run jobs/email-security.toml --data-dir data
nosyjackdaw analyze query --help
nosyjackdaw mcp --help
```

`crawl run` and `history run` call the ShoutingToad binary: set `SHOUTING_TOAD_BIN` to its path or put `shouting-toad` on `PATH`.

Every command has `--help`.

## Licence

AGPL-3.0-or-later. See [LICENSE](LICENSE).
