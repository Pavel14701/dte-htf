//! Fuzz target: whole-archive replay (gate 14) — headers, chunk framing,
//! CRC verification, seq discipline, book application, idx-free.
//!
//! Contract: `replay_bytes` either errors cleanly (any corruption class
//! surfaces as a located `ReplayError`) or returns a report; it must
//! never panic on hostile bytes.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let cfg = dte_replay::ReplayConfig {
        verify_idx: false,
        max_seq_regression_reported: 4096,
        checkpoint_every: 0, // checkpoints are not the fuzz target
    };
    // The report is deterministic in the input; running it twice must
    // agree (cheap self-check on a subset of fields).
    if let Ok(report) = dte_replay::replay_bytes(data, cfg) {
        let again = dte_replay::replay_bytes(data, cfg).expect("first pass succeeded");
        assert_eq!(
            report.events_read, again.events_read,
            "replay must be deterministic in its input"
        );
        assert_eq!(report.checkpoint_chain, again.checkpoint_chain);
        assert_eq!(report.files[0].crc_failures, again.files[0].crc_failures);
    }
});
