//! P4 — parametric P(Fill) model (`docs/pricing_design.md` §P4).
//!
//! ```text
//! P(fill) = exp(−k · |distance_ticks|)
//! ```
//!
//! * `distance_ticks = |quote_price − best_price| / tick_size` — distance
//!   of our quote from the touch, in ticks (computed by the caller; this
//!   module takes the tick distance directly).
//! * `k` is calibrated on the archive (queue depletion vs quote distance,
//!   contract §P4). The v0 API is size-independent; the size-conditional
//!   linear penalty («P уменьшается с размером») applies at the caller.
//!
//! Guarantees (pinned P6 gates): `P ∈ [0, 1]`, `P(0) = 1` exactly,
//! non-increasing in distance — enforced for **any** input, including
//! hostile ones (`k < 0` clamps to 0; non-finite distance/k never reach
//! `exp` as NaN; see [`p_fill`]).
//!
//! **Stage I — the calibrated model.** [`PFillModel`] wraps the calibrated
//! logistic P(Fill) (PR №6 stage D/I: kind=[`ModelKind::Logistic`] over the
//! 6 gate-harness features; P6 calibration gate **PASS** — ECE 0.0342 <
//! 0.05, AUC 0.895 on OOS, Platt intercept correction folded in). The
//! exp-decay [`p_fill`] stays the **fallback** model: its semantics and
//! proptest gates are unchanged, and at prod offset-0 quoting it
//! degenerates to the constant P = 1 (`distance_ticks ≡ 0`) — it is only
//! meaningful for off-touch quoting.

use dte_alpha::lin::{sigmoid, ModelError, ModelKind, RidgeModel};

/// P(Fill) configuration (§P4).
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct PFillConfig {
    /// Decay per tick of distance, calibrated on the archive (default 0.5
    /// per the contract: «k — калибруется … config default 0.5»).
    pub k_decay: f64,
}

impl Default for PFillConfig {
    fn default() -> PFillConfig {
        PFillConfig { k_decay: 0.5 }
    }
}

/// Fill probability at `distance_ticks` from the touch with decay `k`.
///
/// Total function: `k < 0` is clamped to 0 (a negative decay would make P
/// grow with distance — a config error, and the monotonicity gate forbids
/// it); `k = +∞` gives the step function `P(0)=1, P(d>0)=0`; a non-finite
/// distance returns 0 (no meaningful proximity → no fill). For valid
/// inputs `P = exp(−k·|d|)` exactly, `P(0) = 1.0` for every finite or
/// infinite `k ≥ 0`.
#[must_use]
pub fn p_fill(distance_ticks: f64, k: f64) -> f64 {
    if !distance_ticks.is_finite() {
        return 0.0;
    }
    let k = if k.is_finite() {
        k.max(0.0)
    } else {
        f64::INFINITY
    };
    if k == 0.0 {
        return 1.0;
    }
    if k.is_infinite() {
        return if distance_ticks == 0.0 { 1.0 } else { 0.0 };
    }
    // −k·|d| ≤ 0 and finite → exp ∈ (0, 1]; the clamp is documentation.
    (-k * distance_ticks.abs()).exp().clamp(0.0, 1.0)
}

/// The **calibrated** logistic P(Fill) model (PR №6 stage D/I) — a typed
/// wrapper over a dte-alpha [`RidgeModel`] with `kind = Logistic`.
///
/// * **Score vs probability:** [`RidgeModel::predict`] returns the LINEAR
///   score for every kind; for Logistic that score is the log-odds, so the
///   probability is `sigmoid(score)`
///   ([`predict_proba`](PFillModel::predict_proba)). The wrapper exists to
///   make that call-site convention total: a non-Logistic model is refused
///   at construction (see [`PFillModel::from_model`]) instead of silently
///   interpreting a fraction-of-mid Ridge score as a log-odds.
/// * **Feature order (pinned by the P6 gate harness, 6 columns):**
///   `[distance_ticks, q_ahead_lots, size_lots, spread_ticks, trade_rate,
///   queue_depletion_rate]` — queue depth and order size enter as
///   **raw/1000** (documented gate-harness scale; 0.005-coin quote → 5.0,
///   a 1M-raw level → 1000.0), `distance_ticks = |quote − touch| / tick`,
///   spread in fractional ticks, trade rate = trades in the extractor's
///   rolling window, and the depletion rate = trailing-250 ms level-qty
///   velocity (raw qty per ms). The feature COUNT is the model's `p`
///   ([`predict`](RidgeModel::predict) asserts the shape).
/// * **Intercept convention (serialization):** the stored `intercept`
///   ALREADY carries the Platt recalibration correction — the balanced
///   class weighting of the P6 fit shifts the log-odds baseline, and the
///   1-D Newton recalibration (Δc = −2.3485) is **folded into the
///   intercept before `to_json`**, so a round-tripped model predicts
///   calibrated probabilities directly with no post-load correction step.
///   Consumers must NOT add Δc again.
/// * **Calibration status:** trained on the 3-class gate-harness dataset
///   (FILLED / CANCEL_BEFORE_TOUCH / CANCEL_AFTER_TOUCH, third class
///   excluded); P6 gate **PASS** — ECE(logistic recalibrated) = 0.0342 <
///   0.05 on OOS, AUC 0.895. The exp-decay [`p_fill`] remains the
///   fallback for off-touch quoting.
#[derive(Clone, Debug, PartialEq)]
pub struct PFillModel {
    /// The validated Logistic model (log-odds score + folded intercept).
    model: RidgeModel,
}

impl PFillModel {
    /// Wrap a fitted Logistic model. Returns
    /// `Err(ModelError::BadFormat(..))` when `model.kind` is not
    /// [`ModelKind::Logistic`] — every other kind's `predict` output is a
    /// plain regression score, and interpreting it as a log-odds would be
    /// a silent unit error (validated loudly instead, per the crate
    /// convention of refusing wrong-shaped/wrong-kind inputs at the
    /// boundary).
    pub fn from_model(model: RidgeModel) -> Result<PFillModel, ModelError> {
        if model.kind != ModelKind::Logistic {
            return Err(ModelError::BadFormat(
                "PFillModel requires kind=logistic (predict is a log-odds score)",
            ));
        }
        Ok(PFillModel { model })
    }

    /// Load a serialized P(Fill) model written by
    /// [`RidgeModel::to_json`] (the production artifact path: the P6
    /// gate harness persists the calibrated model; the engine/orchestrator
    /// re-hydrates it here).
    ///
    /// The SAME kind check as [`PFillModel::from_model`] applies — the
    /// parsed model must be [`ModelKind::Logistic`] (the raw JSON carries
    /// the kind token, and [`RidgeModel::from_json`] already validates the
    /// token and the shape; a non-logistic payload is refused here a
    /// second time so the log-odds interpretation stays total at this
    /// boundary too).
    ///
    /// **Intercept convention (artifact contract):** the serialized
    /// `intercept` ALREADY includes the Platt recalibration correction —
    /// the P6 calibration folds Δc into the intercept *before* `to_json`
    /// (see the type-level doc). A loaded model therefore predicts
    /// calibrated probabilities directly via
    /// [`predict_proba`](PFillModel::predict_proba); consumers must NOT
    /// add Δc again.
    pub fn from_json(s: &str) -> Result<PFillModel, ModelError> {
        let model = RidgeModel::from_json(s)?;
        if model.kind != ModelKind::Logistic {
            return Err(ModelError::BadFormat(
                "PFillModel requires kind=logistic (predict is a log-odds score)",
            ));
        }
        Ok(PFillModel { model })
    }

    /// The wrapped model (kind, weights, folded intercept) — read access
    /// for orchestration/telemetry.
    #[must_use]
    pub const fn model(&self) -> &RidgeModel {
        &self.model
    }

    /// Calibrated fill probability for one gate-harness feature row
    /// (order documented on [`PFillModel`]). `sigmoid` is a hard-clamped
    /// Padé surrogate with range `[0, 1]` by construction; defensively the
    /// result is additionally clamped into `[0, 1]`, and a **non-finite**
    /// score (reachable only from a corrupt/hostile model or feature row —
    /// NaN propagates through `sigmoid`'s clamps) degrades to `0.0` = "no
    /// fill" (the conservative end for sizing: the caller scales the quote
    /// down to its floor instead of NaN-poisoning the decision).
    #[must_use]
    pub fn predict_proba(&self, features: &[f64]) -> f64 {
        let score = self.model.predict(features);
        let p = sigmoid(score);
        if p.is_finite() {
            p.clamp(0.0, 1.0)
        } else {
            0.0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_values_default_k() {
        // k = 0.5: P(0)=1, P(1 tick)=exp(-0.5)≈0.6065, P(4 ticks)≈0.1353
        assert_eq!(p_fill(0.0, 0.5), 1.0);
        assert!((p_fill(1.0, 0.5) - (-0.5f64).exp()).abs() < 1e-15);
        assert!((p_fill(4.0, 0.5) - (-2.0f64).exp()).abs() < 1e-15);
        assert_eq!(p_fill(f64::INFINITY, 0.5), 0.0);
    }

    #[test]
    fn hostile_inputs_stay_bounded_and_monotone() {
        assert_eq!(p_fill(2.0, -3.0), 1.0, "negative k clamps to 0 → P=1");
        assert_eq!(p_fill(0.0, f64::NAN), 1.0, "k=inf at d=0 → P(0)=1");
        assert_eq!(p_fill(1.0, f64::NAN), 0.0);
        assert_eq!(p_fill(f64::NAN, 0.5), 0.0);
        assert_eq!(p_fill(1.0, f64::INFINITY), 0.0);
        assert!(p_fill(1e308, 1.0) == 0.0);
    }

    /// A synthetic logistic P(Fill) model (identity standardization,
    /// "Platt-folded" negative intercept) over the pinned 6-feature row.
    fn synthetic_logistic() -> RidgeModel {
        RidgeModel {
            weights: vec![0.4, -0.1, 0.05, -0.2, 1.5, -0.75],
            // Artifact convention: the intercept already carries the Platt
            // correction (Δc folded in before to_json).
            intercept: -2.3485,
            col_mean: vec![0.0; 6],
            col_std: vec![1.0; 6],
            kind: ModelKind::Logistic,
        }
    }

    #[test]
    fn from_json_round_trips_predictions_bit_identically() {
        let model = PFillModel::from_model(synthetic_logistic()).expect("logistic kind");
        let json = model.model().to_json().expect("finite coefficients");
        let loaded = PFillModel::from_json(&json).expect("round trip");
        // Gate-harness feature rows spanning the realistic range.
        let rows: Vec<[f64; 6]> = vec![
            [0.0, 5.0, 5.0, 1.0, 0.0, 0.0],
            [2.5, 1000.0, 5.0, 2.0, 7.0, 0.02],
            [0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            [10.0, 1.0e3, 1.0e3, 5.5, 25.0, -0.5],
        ];
        for row in &rows {
            let before = model.predict_proba(row);
            let after = loaded.predict_proba(row);
            assert_eq!(
                before, after,
                "round-tripped model must predict identical probabilities"
            );
        }
        // And the loaded wrapper still refuses a re-wrapped kind drift.
        assert_eq!(loaded, PFillModel::from_json(&json).expect("idempotent"));
    }

    #[test]
    fn from_json_refuses_non_logistic_kinds() {
        let mut ridge = synthetic_logistic();
        ridge.kind = ModelKind::Ridge;
        let json = ridge.to_json().expect("finite coefficients");
        let err = PFillModel::from_json(&json).expect_err("ridge kind must be refused");
        assert!(
            matches!(err, ModelError::BadFormat(msg) if msg.contains("kind=logistic")),
            "wrong error for non-logistic payload: {err:?}"
        );
        // A huber payload (with its kind-specific "delta" key) is likewise
        // refused before it could ever be read as a log-odds.
        let mut huber = synthetic_logistic();
        huber.kind = ModelKind::Huber { delta: 1.0 };
        let json = huber.to_json().expect("finite coefficients");
        assert!(PFillModel::from_json(&json).is_err());
        // Garbage that RidgeModel::from_json rejects propagates as-is.
        assert!(PFillModel::from_json("not json at all").is_err());
    }
}
