//! Dense linear algebra on `Vec<f64>` — closed-form models in pure Rust
//! (`docs/truth_engine_design.md` §2.2, no external deps).
//!
//! **Conventions (fixed by the design contract):**
//! * Columns are **standardized** before fitting (mean 0, std 1; a
//!   constant column keeps std = 1 so its weight decouples). Mean/std are
//!   part of the model — [`RidgeModel::predict`] re-uses the *stored*
//!   standardization, so train-serve skew is impossible by construction.
//! * `lambda` is on the standardized scale (per the contract §2.2).
//! * Weights returned by [`ridge_solve`]/[`elastic_net`] live in the
//!   **standardized space** (coefficients per standardized column, fitted
//!   to *centered* `y`). [`RidgeModel::intercept`] = `mean(y)` —
//!   prediction is `intercept + Σ w_j·(x_j − mean_j)/std_j`, i.e. the
//!   column means are absorbed by the stored standardization itself
//!   (callers wanting raw-scale coefficients use `w_j / col_std_j`).
//!
//! **Numerics (p ≤ 16 by design):** the normal equations are solved by
//! Gaussian elimination with **partial pivoting** (largest-|pivot| row
//! swap) — necessary because `XᵀX` is squares-conditioned and can be
//! near-singular under collinear features even though `+λI` makes it
//! positive definite. If the best pivot magnitude still falls below
//! `PIVOT_EPS = 1e-12` (degenerate direction, e.g. a duplicated column at
//! `λ = 0`), the pivot is substituted with `±PIVOT_EPS`: the solve stays
//! total, deterministic and effectively zeroes that direction (a
//! Tikhonov-style fallback), instead of panicking or returning NaN.

/// Design ceiling on model features (contract §2.2: p ≤ 16).
pub const MAX_MODEL_FEATURES: usize = 16;
/// Smallest acceptable pivot magnitude; below it the elimination
/// substitutes the guard value (see the numerics note in the module docs).
const PIVOT_EPS: f64 = 1e-12;
/// Numeric floor for standardization std (constant columns keep 1.0).
const STD_EPS: f64 = 1e-12;

/// Model family stored in [`RidgeModel::kind`] (serialization discriminator).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ModelKind {
    /// Closed-form Ridge (Gaussian elimination on normal equations).
    Ridge,
    /// ElasticNet coordinate descent.
    ElasticNet,
}

impl ModelKind {
    /// Wire token in the serialized model.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            ModelKind::Ridge => "ridge",
            ModelKind::ElasticNet => "elastic_net",
        }
    }

    /// From the wire token; `None` on unknown.
    #[must_use]
    pub fn from_token(s: &str) -> Option<ModelKind> {
        match s {
            "ridge" => Some(ModelKind::Ridge),
            "elastic_net" => Some(ModelKind::ElasticNet),
            _ => None,
        }
    }
}

/// Model persistence / shape errors (no external error crates).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelError {
    /// A weight/statistic is not finite — serialization refuses to write
    /// JSON that other parsers would silently mangle.
    NonFinite,
    /// The text is not a model produced by [`RidgeModel::to_json`].
    BadFormat(&'static str),
    /// Array lengths disagree with the declared `p`.
    ShapeMismatch,
}

impl core::fmt::Display for ModelError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            ModelError::NonFinite => write!(f, "non-finite model value"),
            ModelError::BadFormat(why) => write!(f, "bad model JSON: {why}"),
            ModelError::ShapeMismatch => write!(f, "model arrays disagree with declared p"),
        }
    }
}

impl std::error::Error for ModelError {}

/// A fitted linear model with its **stored standardization**.
///
/// Prediction is `intercept + Σ w_j · (x_j − mean_j) / std_j` — the exact
/// transformation training used, so inference cannot drift from research.
#[derive(Clone, Debug, PartialEq)]
pub struct RidgeModel {
    /// Standardized-space weights (one per feature).
    pub weights: Vec<f64>,
    /// Intercept in original `y` units.
    pub intercept: f64,
    /// Per-column training means (used by predict).
    pub col_mean: Vec<f64>,
    /// Per-column training stds (used by predict; 1.0 for constant cols).
    pub col_std: Vec<f64>,
    /// Model family.
    pub kind: ModelKind,
}

impl RidgeModel {
    /// Fit Ridge in closed form: `w = (X̃ᵀX̃ + λI)⁻¹ X̃ᵀỹ`.
    ///
    /// Panics (documented contract) when `x.len() != n·p` or `y.len() != n`,
    /// `p == 0` or `p > [`MAX_MODEL_FEATURES`]`, or `n == 0`.
    #[must_use]
    pub fn fit_ridge(x: &[f64], y: &[f64], n: usize, p: usize, lambda: f64) -> RidgeModel {
        let (weights, col_mean, col_std, y_mean) = fit_common(x, y, n, p, |xs, ys| {
            let mut a = vec![0.0; p * p];
            gram(xs, n, p, &mut a);
            for j in 0..p {
                a[j * p + j] += lambda.max(0.0);
            }
            let mut b = vec![0.0; p];
            xty(xs, ys, n, p, &mut b);
            solve_dense(&mut a, &mut b, p)
        });
        // Predict re-standardizes with the stored means/stds, so the
        // intercept in original y units is exactly mean(y).
        RidgeModel {
            weights,
            intercept: y_mean,
            col_mean,
            col_std,
            kind: ModelKind::Ridge,
        }
    }

    /// Fit ElasticNet by coordinate descent on standardized columns:
    /// `min (1/2n)‖ỹ − X̃w‖² + λ·(α‖w‖₁ + (1−α)/2·‖w‖²)`.
    ///
    /// Cycles over coordinates until the largest weight move is below `tol`
    /// or `max_iter` epochs elapse; starts from zero weights
    /// (deterministic). "Warm restarts" at the orchestrator level are calls
    /// with a refined `λ` — no iteration state is carried.
    /// Panics under the same contract as [`RidgeModel::fit_ridge`].
    // 8-arg signature is pinned by the design contract (§2.2) and mirrors
    // sklearn's ElasticNet parameter block — splitting it into a params
    // struct would break the documented API.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn fit_elastic_net(
        x: &[f64],
        y: &[f64],
        n: usize,
        p: usize,
        alpha: f64,
        lambda: f64,
        max_iter: usize,
        tol: f64,
    ) -> RidgeModel {
        let (weights, col_mean, col_std, y_mean) = fit_common(x, y, n, p, |xs, ys| {
            coordinate_descent(xs, ys, n, p, alpha, lambda, max_iter, tol)
        });
        // Same convention as fit_ridge: predict re-standardizes.
        RidgeModel {
            weights,
            intercept: y_mean,
            col_mean,
            col_std,
            kind: ModelKind::ElasticNet,
        }
    }

    /// Predict one row using the STORED standardization (§2.2: the same
    /// code path training used — skew impossible by construction).
    ///
    /// Panics when `x_row.len() != weights.len()` (caller shape bug — the
    /// model is p-dimensional; silent truncation would be a wrong answer).
    #[must_use]
    pub fn predict(&self, x_row: &[f64]) -> f64 {
        assert_eq!(
            x_row.len(),
            self.weights.len(),
            "predict: feature count mismatch"
        );
        let mut acc = self.intercept;
        for (j, &xj) in x_row.iter().enumerate() {
            acc += ((xj - self.col_mean[j]) / self.col_std[j]) * self.weights[j];
        }
        acc
    }

    /// Serialize the model — minimal deterministic JSON written by this
    /// crate and parsed only by [`RidgeModel::from_json`] (serde is not a
    /// dependency by design; the format is pinned by round-trip tests).
    /// Floats use Rust's shortest round-trip `Display`; non-finite values
    /// are refused ([`ModelError::NonFinite`]).
    pub fn to_json(&self) -> Result<String, ModelError> {
        Ok(format!(
            "{{\"kind\":\"{}\",\"p\":{},\"intercept\":{},\"col_mean\":{},\"col_std\":{},\"weights\":{}}}",
            self.kind.as_str(),
            self.weights.len(),
            fmt_f64(self.intercept)?,
            fmt_f64_slice(&self.col_mean)?,
            fmt_f64_slice(&self.col_std)?,
            fmt_f64_slice(&self.weights)?,
        ))
    }

    /// Parse a model written by [`RidgeModel::to_json`]. Refuses anything
    /// the writer could not have produced (shape mismatches, unknown kind,
    /// non-finite floats, trailing garbage).
    pub fn from_json(s: &str) -> Result<RidgeModel, ModelError> {
        let mut p = JsonParser::new(s);
        p.expect_byte(b'{')?;
        let mut kind = None;
        let mut p_declared: Option<usize> = None;
        let mut intercept = None;
        let mut col_mean: Option<Vec<f64>> = None;
        let mut col_std: Option<Vec<f64>> = None;
        let mut weights: Option<Vec<f64>> = None;
        loop {
            let key = p.parse_string()?;
            p.expect_byte(b':')?;
            match key.as_str() {
                "kind" => {
                    let k = p.parse_string()?;
                    kind = Some(
                        ModelKind::from_token(&k)
                            .ok_or(ModelError::BadFormat("unknown kind token"))?,
                    );
                }
                "p" => {
                    let v = p.parse_f64()?;
                    if v.fract() != 0.0 || v < 1.0 || v > MAX_MODEL_FEATURES as f64 {
                        return Err(ModelError::BadFormat("p out of range"));
                    }
                    p_declared = Some(v as usize);
                }
                "intercept" => intercept = Some(p.parse_f64()?),
                "col_mean" => col_mean = Some(p.parse_f64_array()?),
                "col_std" => col_std = Some(p.parse_f64_array()?),
                "weights" => weights = Some(p.parse_f64_array()?),
                _ => return Err(ModelError::BadFormat("unknown key")),
            }
            match p.next_byte()? {
                b',' => {
                    p.pos += 1;
                }
                b'}' => {
                    p.pos += 1;
                    break;
                }
                _ => return Err(ModelError::BadFormat("expected ',' or '}'")),
            }
        }
        p.expect_end()?;
        let weights = weights.ok_or(ModelError::BadFormat("missing weights"))?;
        let col_mean = col_mean.ok_or(ModelError::BadFormat("missing col_mean"))?;
        let col_std = col_std.ok_or(ModelError::BadFormat("missing col_std"))?;
        let intercept = intercept.ok_or(ModelError::BadFormat("missing intercept"))?;
        let kind = kind.ok_or(ModelError::BadFormat("missing kind"))?;
        let p_declared = p_declared.ok_or(ModelError::BadFormat("missing p"))?;
        if weights.len() != col_mean.len() || weights.len() != col_std.len() {
            return Err(ModelError::ShapeMismatch);
        }
        if weights.len() != p_declared {
            return Err(ModelError::ShapeMismatch);
        }
        Ok(RidgeModel {
            weights,
            intercept,
            col_mean,
            col_std,
            kind,
        })
    }
}

/// Format one finite float (shortest round-trip) or refuse non-finite.
fn fmt_f64(v: f64) -> Result<String, ModelError> {
    if v.is_finite() {
        Ok(format!("{v}"))
    } else {
        Err(ModelError::NonFinite)
    }
}

/// Format a `[f64]` as a JSON array of finite floats.
fn fmt_f64_slice(v: &[f64]) -> Result<String, ModelError> {
    let mut s = String::from("[");
    for (i, x) in v.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&fmt_f64(*x)?);
    }
    s.push(']');
    Ok(s)
}

/// Minimal JSON scanner for the exact shape [`RidgeModel::to_json`] writes.
struct JsonParser<'a> {
    b: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn new(s: &'a str) -> JsonParser<'a> {
        JsonParser {
            b: s.as_bytes(),
            pos: 0,
        }
    }

    fn skip_ws(&mut self) {
        while self.pos < self.b.len() && matches!(self.b[self.pos], b' ' | b'\t' | b'\n' | b'\r') {
            self.pos += 1;
        }
    }

    fn next_byte(&mut self) -> Result<u8, ModelError> {
        self.skip_ws();
        self.b
            .get(self.pos)
            .copied()
            .ok_or(ModelError::BadFormat("unexpected end"))
    }

    fn expect_byte(&mut self, c: u8) -> Result<(), ModelError> {
        let got = self.next_byte()?;
        if got != c {
            return Err(ModelError::BadFormat("unexpected character"));
        }
        self.pos += 1;
        Ok(())
    }

    /// All bytes consumed (ignoring trailing whitespace)?
    fn expect_end(&mut self) -> Result<(), ModelError> {
        self.skip_ws();
        if self.pos == self.b.len() {
            Ok(())
        } else {
            Err(ModelError::BadFormat("trailing bytes after model"))
        }
    }

    /// Parse a quoted string (no escapes — the writer never emits them).
    fn parse_string(&mut self) -> Result<String, ModelError> {
        self.expect_byte(b'"')?;
        let start = self.pos;
        while self.pos < self.b.len() && self.b[self.pos] != b'"' {
            self.pos += 1;
        }
        if self.pos >= self.b.len() {
            return Err(ModelError::BadFormat("unterminated string"));
        }
        let s = core::str::from_utf8(&self.b[start..self.pos])
            .map_err(|_| ModelError::BadFormat("non-utf8 string"))?
            .to_owned();
        self.pos += 1; // closing quote
        Ok(s)
    }

    /// Parse one number token (JSON number subset) and require finiteness.
    fn parse_f64(&mut self) -> Result<f64, ModelError> {
        self.skip_ws();
        let start = self.pos;
        while self.pos < self.b.len()
            && matches!(
                self.b[self.pos],
                b'0'..=b'9' | b'+' | b'-' | b'.' | b'e' | b'E'
            )
        {
            self.pos += 1;
        }
        if self.pos == start {
            return Err(ModelError::BadFormat("expected a number"));
        }
        let tok = core::str::from_utf8(&self.b[start..self.pos])
            .map_err(|_| ModelError::BadFormat("non-utf8 number"))?;
        let v: f64 = tok
            .parse()
            .map_err(|_| ModelError::BadFormat("bad number"))?;
        if !v.is_finite() {
            return Err(ModelError::NonFinite);
        }
        Ok(v)
    }

    /// Parse `[f64, f64, ...]` (possibly empty).
    fn parse_f64_array(&mut self) -> Result<Vec<f64>, ModelError> {
        self.expect_byte(b'[')?;
        let mut out = Vec::new();
        if self.next_byte()? == b']' {
            self.pos += 1;
            return Ok(out);
        }
        loop {
            out.push(self.parse_f64()?);
            match self.next_byte()? {
                b',' => self.pos += 1,
                b']' => {
                    self.pos += 1;
                    return Ok(out);
                }
                _ => return Err(ModelError::BadFormat("expected ',' or ']' in array")),
            }
        }
    }
}

/// Shared fitting path: validate shapes, standardize, delegate the solver;
/// returns (weights, col_mean, col_std, mean(y)).
fn fit_common(
    x: &[f64],
    y: &[f64],
    n: usize,
    p: usize,
    solve: impl FnOnce(&[f64], &[f64]) -> Vec<f64>,
) -> (Vec<f64>, Vec<f64>, Vec<f64>, f64) {
    assert_eq!(x.len(), n * p, "x must be row-major n×p");
    assert_eq!(y.len(), n, "y length must equal n");
    assert!(p >= 1, "at least one feature required");
    assert!(
        p <= MAX_MODEL_FEATURES,
        "p exceeds the design ceiling (MAX_MODEL_FEATURES)"
    );
    assert!(n >= 1, "at least one observation required");
    let (xs, col_mean, col_std) = standardize_columns(x, n, p);
    let y_mean = y.iter().sum::<f64>() / n as f64;
    let ys: Vec<f64> = y.iter().map(|&v| v - y_mean).collect();
    let weights = solve(&xs, &ys);
    (weights, col_mean, col_std, y_mean)
}

/// Standardize columns: returns (X̃ row-major, means, stds).
/// A column with std ≤ `STD_EPS` (constant) keeps std = 1.0.
fn standardize_columns(x: &[f64], n: usize, p: usize) -> (Vec<f64>, Vec<f64>, Vec<f64>) {
    let mut col_mean = vec![0.0; p];
    for i in 0..n {
        for (j, m) in col_mean.iter_mut().enumerate() {
            *m += x[i * p + j];
        }
    }
    for m in &mut col_mean {
        *m /= n as f64;
    }
    let mut col_std = vec![0.0; p];
    for i in 0..n {
        for (j, s) in col_std.iter_mut().enumerate() {
            let d = x[i * p + j] - col_mean[j];
            *s += d * d;
        }
    }
    for s in &mut col_std {
        let v = (*s / n as f64).sqrt();
        *s = if v > STD_EPS { v } else { 1.0 };
    }
    let mut xs = vec![0.0; n * p];
    for i in 0..n {
        for j in 0..p {
            xs[i * p + j] = (x[i * p + j] - col_mean[j]) / col_std[j];
        }
    }
    (xs, col_mean, col_std)
}

/// `a += X̃ᵀX̃` (row-major p×p, symmetric).
fn gram(xs: &[f64], n: usize, p: usize, a: &mut [f64]) {
    for i in 0..n {
        for j in 0..p {
            let xij = xs[i * p + j];
            if xij == 0.0 {
                continue;
            }
            for k in j..p {
                let v = xij * xs[i * p + k];
                a[j * p + k] += v;
                if k != j {
                    a[k * p + j] += v;
                }
            }
        }
    }
}

/// `b += X̃ᵀys`.
fn xty(xs: &[f64], ys: &[f64], n: usize, p: usize, b: &mut [f64]) {
    for i in 0..n {
        let yi = ys[i];
        for j in 0..p {
            b[j] += xs[i * p + j] * yi;
        }
    }
}

/// Gaussian elimination with partial pivoting on `a` (p×p row-major,
/// destroyed) and `b` (length p, becomes the solution). Tiny-pivot guard:
/// see the module numerics note.
fn solve_dense(a: &mut [f64], b: &mut [f64], p: usize) -> Vec<f64> {
    for col in 0..p {
        // Partial pivot: largest |a[row][col]| for row ≥ col.
        let mut best = col;
        let mut best_abs = a[col * p + col].abs();
        for row in col + 1..p {
            let v = a[row * p + col].abs();
            if v > best_abs {
                best_abs = v;
                best = row;
            }
        }
        if best != col {
            for k in 0..p {
                a.swap(col * p + k, best * p + k);
            }
            b.swap(col, best);
        }
        // Degenerate direction: substitute the guard pivot (deterministic
        // fallback, effectively zeroes this direction).
        let pivot = a[col * p + col];
        let pivot = if pivot.abs() < PIVOT_EPS {
            PIVOT_EPS.copysign(pivot)
        } else {
            pivot
        };
        a[col * p + col] = pivot;
        // Eliminate below.
        for row in col + 1..p {
            let factor = a[row * p + col] / pivot;
            if factor == 0.0 {
                continue;
            }
            a[row * p + col] = 0.0;
            for k in col + 1..p {
                a[row * p + k] -= factor * a[col * p + k];
            }
            b[row] -= factor * b[col];
        }
    }
    // Back substitution.
    let mut out = vec![0.0; p];
    for row in (0..p).rev() {
        let mut s = b[row];
        for k in row + 1..p {
            s -= a[row * p + k] * out[k];
        }
        let pivot = a[row * p + row];
        let pivot = if pivot.abs() < PIVOT_EPS {
            PIVOT_EPS.copysign(pivot)
        } else {
            pivot
        };
        out[row] = s / pivot;
    }
    out
}

/// Coordinate descent on standardized data; returns the weights.
/// 8 positional args mirror the public pinned signature (see
/// [`elastic_net`]); internal helper keeps the same shape for symmetry.
#[allow(clippy::too_many_arguments)]
fn coordinate_descent(
    xs: &[f64],
    ys: &[f64],
    n: usize,
    p: usize,
    alpha: f64,
    lambda: f64,
    max_iter: usize,
    tol: f64,
) -> Vec<f64> {
    let alpha = alpha.clamp(0.0, 1.0);
    let lambda = lambda.max(0.0);
    // Column norms z_j = mean(x̃_j²) (≈ 1 after standardization; computed
    // for robustness, never assumed).
    let mut z = vec![0.0; p];
    for i in 0..n {
        for j in 0..p {
            z[j] += xs[i * p + j] * xs[i * p + j];
        }
    }
    for v in &mut z {
        *v /= n as f64;
    }
    // Residual r = ỹ − X̃w, maintained incrementally (w starts at 0).
    let mut r: Vec<f64> = ys.to_vec();
    let mut w = vec![0.0; p];
    for _ in 0..max_iter {
        let mut max_delta = 0.0f64;
        for j in 0..p {
            // ρ_j = mean(x̃_j · (r + x̃_j·w_j)) — partial residual.
            let mut rho = 0.0;
            for i in 0..n {
                rho += xs[i * p + j] * (r[i] + xs[i * p + j] * w[j]);
            }
            rho /= n as f64;
            let l1 = lambda * alpha;
            let w_new = soft_threshold(rho, l1) / (z[j] + lambda * (1.0 - alpha));
            let delta = w_new - w[j];
            if delta != 0.0 {
                for i in 0..n {
                    r[i] -= xs[i * p + j] * delta;
                }
                max_delta = max_delta.max(delta.abs());
            }
            w[j] = w_new;
        }
        if max_delta < tol {
            break;
        }
    }
    w
}

/// Soft-threshold operator `S(ρ, t) = sign(ρ)·max(|ρ| − t, 0)`.
fn soft_threshold(rho: f64, t: f64) -> f64 {
    if rho > t {
        rho - t
    } else if rho < -t {
        rho + t
    } else {
        0.0
    }
}

/// Closed-form Ridge on raw (unstandardized-by-caller) data.
///
/// Returns standardized-space weights: the function computes the column
/// mean/std itself; callers that keep a [`RidgeModel`] should prefer
/// [`RidgeModel::fit_ridge`] (which also stores them). `n` observations ×
/// `p` features (row-major `x`); `λ` on the standardized scale. See the
/// module docs for the numerics contract (partial pivoting, tiny-pivot
/// guard). Panics on shape mismatches, `p = 0` or `p > 16`.
#[must_use]
pub fn ridge_solve(x: &[f64], y: &[f64], n: usize, p: usize, lambda: f64) -> Vec<f64> {
    let (weights, _, _, _) = fit_common(x, y, n, p, |xs, ys| {
        let mut a = vec![0.0; p * p];
        gram(xs, n, p, &mut a);
        for j in 0..p {
            a[j * p + j] += lambda.max(0.0);
        }
        let mut b = vec![0.0; p];
        xty(xs, ys, n, p, &mut b);
        solve_dense(&mut a, &mut b, p)
    });
    weights
}

/// ElasticNet coordinate descent on raw (unstandardized-by-caller) data.
/// Returns standardized-space weights (see [`ridge_solve`]); the model
/// wrapper is [`RidgeModel::fit_elastic_net`]. `alpha` = L1 share (0 =
/// pure L2, 1 = pure LASSO), `lambda` ≥ 0 on the standardized scale.
// 8-arg signature pinned by the design contract (§2.2).
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn elastic_net(
    x: &[f64],
    y: &[f64],
    n: usize,
    p: usize,
    alpha: f64,
    lambda: f64,
    max_iter: usize,
    tol: f64,
) -> Vec<f64> {
    let (weights, _, _, _) = fit_common(x, y, n, p, |xs, ys| {
        coordinate_descent(xs, ys, n, p, alpha, lambda, max_iter, tol)
    });
    weights
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn soft_threshold_known_values() {
        assert_eq!(soft_threshold(3.0, 1.0), 2.0);
        assert_eq!(soft_threshold(-3.0, 1.0), -2.0);
        assert_eq!(soft_threshold(0.5, 1.0), 0.0);
        assert_eq!(soft_threshold(-0.5, 1.0), 0.0);
    }

    #[test]
    fn solve_dense_3x3_partial_pivot() {
        // Deliberately ill-ordered diagonal to force row swaps.
        // System: [[0,1,2],[3,-1,4],[5,6,0.5]]·x = [8, 13, 18.5] → x = [1,2,3].
        let mut a = vec![0.0, 1.0, 2.0, 3.0, -1.0, 4.0, 5.0, 6.0, 0.5];
        let mut b = vec![8.0, 13.0, 18.5];
        let x = solve_dense(&mut a, &mut b, 3);
        assert!((x[0] - 1.0).abs() < 1e-12);
        assert!((x[1] - 2.0).abs() < 1e-12);
        assert!((x[2] - 3.0).abs() < 1e-12);
    }

    #[test]
    fn from_json_rejects_trailing_bytes() {
        let m = RidgeModel::fit_ridge(&[1.0, 2.0, 3.0], &[1.0, 2.0, 3.0], 3, 1, 0.0);
        let s = m.to_json().unwrap();
        let mut junk = s.clone();
        junk.push_str("garbage");
        assert_eq!(
            RidgeModel::from_json(&junk),
            Err(ModelError::BadFormat("trailing bytes after model"))
        );
        // Trailing whitespace is fine.
        assert!(RidgeModel::from_json(&(s + "\n")).is_ok());
    }
}
