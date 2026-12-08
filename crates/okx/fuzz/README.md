# `dte-okx-fuzz` — parser fuzzing (PR 3b)

Zero-panic gate for the OKX v5 adapter's parse→map path: **arbitrary
bytes → `parse_frame` + `Session::handle_message` → `FeedItem`s or
counted `ParseError`, never a panic.**

This directory is its **own cargo workspace** (it is never built by the
root workspace or CI). Run it manually:

```bash
cd crates/okx/fuzz
cargo +nightly fuzz run okx_parse -s none -- -max_total_time=86400
```

## Corpus

`corpus/*.json` are **REAL OKX production-public messages** (raw WS
text frames: books snapshot/updates, trades, funding-rate, subscribe
acks), dumped by the ignored test
`cargo test -p dte-okx --test live_okx dump_corpus -- --ignored`
(env cap: `DTE_CORPUS_MAX`, default 200 — network etiquette: one
bounded session on the public read-only feed). They seed the fuzzer
with the actual wire shapes: 400-deep snapshots, 100 ms aggregated
updates (8–436 levels), px-first level quads, deprecated
`checksum: 0`, numeric-string trade ids.

Add new seeds by re-running the dump; never hand-edit existing files
(they are ground truth for the parser contract).

## Offline enforcement

CI never runs libFuzzer; the same contract is enforced offline by the
bounded deterministic campaign `tests/fuzz_deterministic.rs`
(`parser_never_panics_*`: seeded byte mutations of the real fixtures +
fully random bytes + semantic mutations, ~18k inputs per run) and by
the corpus walkthrough `tests/real_corpus.rs` (every dumped frame must
parse cleanly).
