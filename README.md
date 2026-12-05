<p align="center"><img src="assets/logo/logo-256.png" alt="NosyJackdaw: an engraved jackdaw on orange" width="160" height="160"></p>

# NosyJackdaw

A free, open-source (AGPL-3.0) research engine by N&D Co. You describe a study of many websites as a job file. NosyJackdaw collects the data once, on one machine, with low memory, and lets you ask many questions of it later. It is the sister tool of ShoutingToad and uses its crawler.

Status: early development. Not released.

Build the desktop app with `cargo build --release --features gui --bin nosyjackdaw-app`.

`crawl run` and `history run` run the ShoutingToad binary: set `SHOUTING_TOAD_BIN` to its path or put `shouting-toad` on `PATH`. Robots.txt is always obeyed.
