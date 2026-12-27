# Contributing to NosyJackdaw

Thanks for looking. You can help without writing Rust: write a job template for a study, correct the rules that sort websites into industries, try the program on your system, fix a sentence in the guide.

## Find something to do

- [Good first issues](https://github.com/NDcompany/NosyJackdaw/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22): small, with the place to start and how to test them.
- [Help wanted](https://github.com/NDcompany/NosyJackdaw/issues?q=is%3Aissue+is%3Aopen+label%3A%22help+wanted%22): bigger, or needs hardware we don't have.
- Found a bug or have an idea? [Open an issue](https://github.com/NDcompany/NosyJackdaw/issues/new/choose) before you write a lot of code, so nobody builds something that can't be merged.

To take an issue, write "I'll take this" in it. It is yours for 14 days. After that somebody else may ask for it. If you get stuck, say so in the issue. That is fine, and it helps the next person.

NosyJackdaw is young, and the job format and commands can still change before 1.0. For anything bigger than a day of work, please ask first.

## Set up

You need stable [Rust](https://rustup.rs), 1.90 or newer, and a C++ compiler, because the first build compiles the DuckDB database. That build takes a while and needs a few GB of disk space; later ones are quick. On Linux the desktop app also needs the usual window libraries.

```bash
git clone https://github.com/<you>/NosyJackdaw
cd NosyJackdaw
cargo test
cargo run -- job validate examples/industries/job.toml
```

| You are changing | Folder | Run before you open a pull request |
| --- | --- | --- |
| A job template or the industry rules (no Rust) | `templates`, `examples` | `cargo run -- job validate <file>.toml` |
| Collecting: site lists, DNS, certificates, crawling, history | `src/frame`, `src/dns`, `src/tls`, `src/crawl`, `src/history` | `cargo test` |
| Sorting and checking by hand | `src/classify`, `src/handcheck` | `cargo test` |
| Queries and reports | `src/analyze`, `src/report` | `cargo test`, and look at a report |
| The queue | `src/queue`, `src/wave.rs` | `cargo test` |
| MCP server for AI agents | `src/mcp` | `cargo test` |
| Desktop app | `src/app` | `cargo run --features gui --bin nosyjackdaw-app`, and add a screenshot |
| Guide | the [wiki](https://github.com/NDcompany/NosyJackdaw/wiki) | send the new text in an issue; the wiki takes no pull requests |

For any Rust change, also run `cargo fmt --check`. The automatic checks run the tests on Linux and Windows and make sure the desktop app compiles.

## Open a pull request

1. Fork the repository and make a branch in your fork.
2. Change one thing per pull request. Small ones get reviewed first.
3. Add or change a test when you change behaviour.
4. Fill in the short form that opens with the pull request.

A few rules keep the tool safe:

- robots.txt is always obeyed. There is no switch for it, and there won't be one.
- We take no changes that get around a login, a CAPTCHA or a block.
- Studies are about websites and companies, not about people. Don't add checks that collect personal data.
- Memory stays small: read rows one after the other, never a whole dataset at once. The `*_memory.rs` tests guard this.
- A page or a server we read can be hostile. It must not be able to start a program or write outside the data folder.
- Tests don't depend on a live website.
- A new crate needs a reason in the pull request.
- AI tools are fine. Say that you used one, read every line yourself and test it. We close pull requests that nobody has run.

## What happens next

1. The first time you contribute, a maintainer starts the automatic checks by hand.
2. We read the change and try it.
3. We answer within 7 days, with a yes, with questions, or with a no and the reason.
4. Every merged pull request becomes one commit on `main`, so a change that causes trouble can be taken out again without touching the others.
5. Your change ships in the next release, and the release notes name you.

## Credit

There is no money in this today. What you get is credit, for code and also for testing, translation and documentation: in the release notes, in the contributors list in the [README](README.md#contributors), and on the [ScriptXeno](https://scriptxeno.github.io) blog.

We only list people who say yes. Choose the name and link in the pull request form, and ask us at any time to change or remove them.

## Licence

NosyJackdaw is free under the [AGPL-3.0-or-later](LICENSE). By contributing you agree that your work is published under the same licence. You keep the copyright, and there is no agreement to sign.

## Security problems

Please don't open a public issue. Follow [SECURITY.md](SECURITY.md).

## Behaviour

The [code of conduct](CODE_OF_CONDUCT.md) applies everywhere in this project.
