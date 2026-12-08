# `dte-bybit-fuzz` — parser fuzzing (B5)

Zero-panic gate for the Bybit v5 adapter's parse→map path: **arbitrary
bytes → `parse_frame` + `Session::handle_message` → `FeedItem`s or
counted `ParseError`, never a panic.**

This directory is its **own cargo workspace** (it is never built by the
root workspace or CI). Run it manually:

```bash
cd crates/bybit/fuzz
cargo +nightly fuzz run bybit_parse -s none -- -max_total_time=86400
```

## Corpus

`corpus/*.json` are **REAL Bybit testnet messages** (raw WS text frames +
one raw REST snapshot body), dumped by the ignored test
`cargo test -p dte-bybit --test live_testnet dump_corpus -- --ignored`
(env cap: `DTE_CORPUS_MAX`, default 200 — network etiquette: one bounded
session on testnet). They seed the fuzzer with the actual wire shapes:
orderbook snapshots/deltas with `u`/`seq` inside `data`, u-less
snapshots, UUID trade ids, tickers with field subsets, op frames.

Add new seeds by re-running the dump; never hand-edit existing files
(they are ground truth for the parser contract).

## Offline enforcement

CI never runs libFuzzer; the same contract is enforced offline by the
bounded deterministic campaign `tests/fuzz_deterministic.rs`
(`parser_never_panics_*`: seeded byte mutations of the real fixtures +
fully random bytes + semantic mutations, ~18k inputs per run).
