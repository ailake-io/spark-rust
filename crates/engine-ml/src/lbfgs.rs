//! Breeze 2.1's `LBFGS` (as Spark ML calls it: `new LBFGS(maxIter, 10,
//! tol)`), ported from its bytecode so iterates and objective histories match
//! Spark's: two-loop inverse Hessian with the newest `m` pairs, strong Wolfe
//! line search (`c1 = 1e-4`, `c2 = 0.9`, 10 zoom and 10 search steps, first
//! step `1 / |d|`), Breeze's default convergence check (max iterations,
//! relative function values over 20 values, relative gradient norm) and the
//! history reset on a first failure.

/// Result of a run: the last point and every state's objective value (the
/// initial one included), as Spark's `objectiveHistory`.
#[derive(Clone, Debug)]
pub struct LbfgsResult {
    pub x: Vec<f64>,
    pub history: Vec<f64>,
}

struct Failure;

fn dot(a: &[f64], b: &[f64]) -> f64 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

fn norm(a: &[f64]) -> f64 {
    dot(a, a).sqrt()
}

#[derive(Clone, Copy)]
struct Bracket {
    t: f64,
    dd: f64,
    fval: f64,
}

/// `CubicLineSearch.interp`.
fn interp(l: Bracket, r: Bracket) -> f64 {
    let d1 = l.dd + r.dd - 3.0 * (l.fval - r.fval) / (l.t - r.t);
    let d2 = (d1 * d1 - l.dd * r.dd).sqrt();
    let multiplier = r.t - l.t;
    let t = r.t - multiplier * (r.dd + d2 - d1) / (r.dd - l.dd + 2.0 * d2);
    let lbound = l.t + 0.1 * (r.t - l.t);
    let ubound = l.t + 0.9 * (r.t - l.t);
    if t < lbound {
        lbound
    } else if t > ubound {
        ubound
    } else {
        t
    }
}

/// `StrongWolfeLineSearch(10, 10).minimize(phi, init)` (no bound).
fn strong_wolfe(phi: &mut dyn FnMut(f64) -> Bracket, init: f64) -> Result<f64, Failure> {
    const C1: f64 = 1e-4;
    const C2: f64 = 0.9;
    let mut low = phi(0.0);
    let (fval, dd) = (low.fval, low.dd);
    if dd > 0.0 {
        return Err(Failure);
    }
    let zoom = |phi: &mut dyn FnMut(f64) -> Bracket, mut low: Bracket, mut hi: Bracket| {
        for _ in 0..10 {
            let t = if low.t > hi.t { interp(hi, low) } else { interp(low, hi) };
            let c = phi(t);
            if t.is_nan() {
                return Err(Failure);
            }
            if c.fval > fval + C1 * c.t * dd || c.fval >= low.fval {
                hi = c;
            } else {
                if c.dd.abs() <= C2 * dd.abs() {
                    return Ok(c.t);
                }
                if c.dd * (hi.t - low.t) >= 0.0 {
                    hi = low;
                }
                low = c;
            }
        }
        Err(Failure)
    };
    let mut t = init;
    for i in 0..10 {
        let c = phi(t);
        if c.fval.is_infinite() || c.fval.is_nan() {
            t /= 2.0;
            continue;
        }
        if c.fval > fval + C1 * t * dd || (c.fval >= low.fval && i > 0) {
            return zoom(phi, low, c);
        }
        if c.dd.abs() <= C2 * dd.abs() {
            return Ok(c.t);
        }
        if c.dd >= 0.0 {
            return zoom(phi, c, low);
        }
        low = c;
        t *= 1.5;
    }
    Err(Failure)
}

/// `ApproximateInverseHessian * grad`, then negated: the descent direction.
fn direction(steps: &[Vec<f64>], deltas: &[Vec<f64>], grad: &[f64]) -> Result<Vec<f64>, Failure> {
    let n = steps.len();
    let diag = if n > 0 {
        let sy = dot(&steps[0], &deltas[0]);
        let yy = dot(&deltas[0], &deltas[0]);
        if sy < 0.0 || sy.is_nan() {
            return Err(Failure);
        }
        sy / yy
    } else {
        1.0
    };
    let mut dir = grad.to_vec();
    let mut rho = vec![0.0; n];
    let mut alpha = vec![0.0; n];
    for i in 0..n {
        rho[i] = dot(&steps[i], &deltas[i]);
        alpha[i] = dot(&steps[i], &dir) / rho[i];
        if alpha[i].is_nan() {
            return Err(Failure);
        }
        for (d, y) in dir.iter_mut().zip(&deltas[i]) {
            *d += -alpha[i] * y;
        }
    }
    for d in &mut dir {
        *d *= diag;
    }
    for i in (0..n).rev() {
        let beta = dot(&deltas[i], &dir) / rho[i];
        for (d, s) in dir.iter_mut().zip(&steps[i]) {
            *d += (alpha[i] - beta) * s;
        }
    }
    for d in &mut dir {
        *d *= -1.0;
    }
    Ok(dir)
}

/// Minimizes `f` (value and gradient) from `x0`.
pub fn minimize(
    f: &mut dyn FnMut(&[f64]) -> (f64, Vec<f64>),
    x0: Vec<f64>,
    max_iter: usize,
    tol: f64,
) -> LbfgsResult {
    const M: usize = 10;
    let (mut value, mut grad) = f(&x0);
    let mut x = x0;
    let initial = value;
    let mut info = vec![f64::INFINITY];
    let mut steps: Vec<Vec<f64>> = Vec::new();
    let mut deltas: Vec<Vec<f64>> = Vec::new();
    let mut iter = 0usize;
    let mut history = vec![value];
    let mut failed_once = false;
    let mut search_failed = false;
    let converged = |iter: usize, value: f64, grad: &[f64], info: &[f64], search_failed: bool| {
        let max = info.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
        iter >= max_iter
            || (info.len() >= 2 && (value - max).abs() <= tol * initial.abs())
            || norm(grad) <= (tol * value.abs()).max(1e-8)
            || search_failed
    };
    while !converged(iter, value, &grad, &info, search_failed) {
        let step = (|| {
            let dir = direction(&steps, &deltas, &grad)?;
            let mut phi = |t: f64| {
                let point: Vec<f64> = x.iter().zip(&dir).map(|(xi, di)| xi + di * t).collect();
                let (fval, g) = f(&point);
                Bracket { t, dd: dot(&g, &dir), fval }
            };
            let init = if iter == 0 { 1.0 / norm(&dir) } else { 1.0 };
            let alpha = strong_wolfe(&mut phi, init)?;
            if alpha * norm(&grad) < 1e-10 {
                return Err(Failure);
            }
            Ok(dir.iter().map(|d| d * alpha).collect::<Vec<f64>>())
        })();
        match step {
            Ok(step) => {
                let next: Vec<f64> = x.iter().zip(&step).map(|(xi, si)| xi + si).collect();
                let (next_value, next_grad) = f(&next);
                steps.insert(0, next.iter().zip(&x).map(|(a, b)| a - b).collect());
                deltas.insert(0, next_grad.iter().zip(&grad).map(|(a, b)| a - b).collect());
                steps.truncate(M);
                deltas.truncate(M);
                info.push(next_value);
                if info.len() > 20 {
                    info.remove(0);
                }
                x = next;
                value = next_value;
                grad = next_grad;
                iter += 1;
                failed_once = false;
            }
            Err(Failure) if !failed_once => {
                failed_once = true;
                steps.clear();
                deltas.clear();
            }
            Err(Failure) => search_failed = true,
        }
        history.push(value);
    }
    LbfgsResult { x, history }
}

#[cfg(test)]
mod tests {
    #[test]
    fn minimizes_a_quadratic() {
        let mut f = |x: &[f64]| {
            let value = (x[0] - 3.0).powi(2) + 10.0 * (x[1] + 1.0).powi(2);
            (value, vec![2.0 * (x[0] - 3.0), 20.0 * (x[1] + 1.0)])
        };
        let result = super::minimize(&mut f, vec![0.0, 0.0], 100, 1e-9);
        assert!((result.x[0] - 3.0).abs() < 1e-6 && (result.x[1] + 1.0).abs() < 1e-6);
        assert!(result.history.windows(2).all(|w| w[1] <= w[0]));
    }
}
