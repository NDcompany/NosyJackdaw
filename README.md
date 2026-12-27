<p align="center"><img src="assets/logo/logo-256.png" alt="NosyJackdaw: an engraved jackdaw on orange" width="160" height="160"></p>

# NosyJackdaw

A free, open-source (AGPL-3.0) engine for studying thousands of websites at once. You describe a study as a job file: which sites, which checks, how often. NosyJackdaw collects the data once, on one machine with little memory, stores it as Parquet and lets you ask as many questions of it as you like with SQL, from the command line, a desktop app or an AI agent over MCP.

It is built by N&D Co. and is the sister tool of [ShoutingToad](https://github.com/NDcompany/ShoutingToad), our open-source SEO spider, which it uses as its crawler.

**Status: early development.** [Download the latest version](https://github.com/NDcompany/NosyJackdaw/releases/latest) for Windows or Linux, or build it from source (below). Expect the job format and CLI to change before 1.0.

**User guide:** the [NosyJackdaw wiki](https://github.com/NDcompany/NosyJackdaw/wiki) covers installation, a quick start, every stage, the queue, the desktop app and the MCP server.

## What a study can collect

| Stage | What it records |
|---|---|
| `frame` | The list of sites to study: from a file (with an optional label column), from a past job's results, sampled from the Common Crawl host graph with simple rules, the websites of places in OpenStreetMap (Overpass), with areas split in four when a query times out, or the homepages listed by a package or repository API, with the query's range split in half until each part fits under the API's cap |
| `dns` | SPF, DMARC, MX, NS and A records, with a concurrency limit, a rate limit and a cache |
| `tls` | Certificate issuer, validity dates, names and protocol, one handshake per host |
| `crawl` | Homepages and key inner pages, through ShoutingToad, HTML kept in a compressed store |
| `history` | Past captures of each site from the Wayback Machine, through ShoutingToad (needs ShoutingToad 1.3.0 or newer) |
| `classify` | Each stored homepage sorted into a class by regex rules (`page`, `not`, `need`, `common_not`, sibling classes tried first, parked and for-sale pages caught from their text), re-run after every rule fix with no re-crawl. It also reads ShoutingToad crawl files directly (`--from-shoutingtoad`) |

Then:

- `analyze` runs SQL over the collected datasets with embedded DuckDB. Queries are read-only and a study file can hold many of them.
- `linkstate` reads ShoutingToad list-mode output and sorts each URL into alive, parked, gone, blocked, error or temp_fail, following redirects, and catches a `.txt` address answered with an HTML page.
- `snapshot git` saves some files of a git repository as they were at the end of each month, for studies of public data repositories.
- `report` turns a study's results into HTML with SVG charts, CSV files and a plain-text summary.
- `queue` runs jobs on a schedule: one heavy job and one Common Crawl reader at a time, a thermal guard that pauses work when the machine runs hot, pause, resume and stop controls, per-job logs, and systemd unit files for unattended Linux machines. Every stage resumes after a crash.
- `mcp` serves 13 tools over the Model Context Protocol (stdio, or HTTP on localhost with a bearer token), so an AI agent can list jobs, check the queue, preview frames, run analyses and build reports.
- A desktop app (egui) for the same jobs and queue.

- `handcheck` draws a seeded random sample per class (leaving out sites judged in earlier draws, or every site of a class for a full check), scores the judged CSVs against a pass mark (22 of 25 by default) and, once every class passes, writes the job's gate file. `handcheck apply` then writes the confirmed set: every classified site except those judged wrong.
- `job run` runs a job's stages in order; it is what the queue starts. A scheduled job keeps its frame frozen and writes each run to a dated wave (`<data>/<job>/waves/<YYYY-MM-DD>/<stage>`), never over an old one; query one wave as `NAME=JOB@YYYY-MM-DD/STAGE`. A run is skipped when the data disk has under 40 GB free (`--min-free-gb`).
- A job can wait on a human: with `[gate] file = "handcheck.done"` and `before = "<stage>"`, `job run` stops before that stage and exits 3, and the queue shows `WAITING ON A HUMAN` in its log, `queue status` and the MCP job tools, frees the slot for other jobs and retries hourly.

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

The [releases page](https://github.com/NDcompany/NosyJackdaw/releases/latest) has ready builds. To build it yourself you need Rust (stable). The first build compiles DuckDB and takes a while.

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

## Lessons from the 2026-12 studies

What our hand-written study scripts ran into on a 7.6 GB research machine, and what NosyJackdaw now does about it:

- Holding every crawl of a stage in memory got the analysis killed. Every stage here streams rows from Parquet, and DuckDB analysis runs under a memory limit with spill to disk.
- Classification rules are only as good as a hand check. `handcheck` makes that a step of the job: seeded draws, no site judged twice, a pass mark per class, and the next stage gated until all classes pass.
- Parked and for-sale pages keep a business-like title; only their text says so. `classify` tests the first 300 characters of text for them.
- Words shared with other trades ("mechanical" for mechanic, "ballroom" for venues) need `not` and `need` rules, and civil-law notaries had to be tried before lawyers (`siblings`).
- A study waiting on a person sat silent for four days and left the machine idle. Waiting is now a loud queue state that lets other jobs run.
- Two Common Crawl readers on one home line slow each other to a crawl: the queue runs one at a time; live crawls may run alongside.
- Trackers that re-measure a panel need a frozen frame, dated snapshots that are never rewritten and a free-disk floor.
- Overpass refuses or times out on large areas. The OpenStreetMap frame source splits an area into quarters until each answers, waits and retries on network errors, and lists what it had to skip.
- The industries study's rules now ship as an example job (`examples/industries/`). Run over the study's own ShoutingToad crawl files, `classify run` gives the same class for every one of 14,978 homepages as the study's Python script, and `handcheck score` gives the same per-class counts on its judged CSVs.

## Contributing

Job templates, bug reports, testing, documentation and code are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) shows how to start, and the [good first issues](https://github.com/NDcompany/NosyJackdaw/contribute) say where to begin and how to test.

## Contributors

People who have helped, listed with their permission. The list starts empty: [be the first](CONTRIBUTING.md).

## Licence

AGPL-3.0-or-later. See [LICENSE](LICENSE).
