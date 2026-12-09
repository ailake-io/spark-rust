use crate::MlVector;
use std::fmt;

pub const MAX_LOCAL_GMM_ROWS: usize = 50_000;
pub const MAX_LOCAL_GMM_DIMENSIONS: usize = 32;
pub const MAX_LOCAL_GMM_ITERATIONS: usize = 100;
pub const MAX_LOCAL_GMM_CELLS: usize = 5_000_000;
const COVARIANCE_FLOOR: f64 = 1e-9;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GaussianCovariance {
    Full,
    Diagonal,
}

#[derive(Clone, Debug)]
pub struct GaussianMixtureConfig {
    pub k: usize,
    pub max_iter: usize,
    pub tol: f64,
    pub seed: u64,
    pub covariance: GaussianCovariance,
}
impl Default for GaussianMixtureConfig {
    fn default() -> Self {
        Self {
            k: 2,
            max_iter: 100,
            tol: 0.01,
            seed: 0,
            covariance: GaussianCovariance::Full,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum GaussianMixtureError {
    InvalidK(usize),
    InvalidIterations(usize),
    InvalidTolerance,
    EmptyInput,
    TooManyRows(usize),
    TooManyDimensions(usize),
    TooManyCells(usize),
    DimensionMismatch {
        row: usize,
        expected: usize,
        actual: usize,
    },
    InvalidValue {
        row: usize,
        feature: usize,
    },
    InvalidWeight {
        row: usize,
    },
    SingularCovariance,
    NonFiniteResult,
}
impl fmt::Display for GaussianMixtureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for GaussianMixtureError {}

/// Local batch EM over Spark-compatible dense/sparse vectors. Optional row weights are
/// nonnegative frequencies; omitted weights are one.
pub struct GaussianMixture;
impl GaussianMixture {
    pub fn fit(
        vectors: &[MlVector],
        config: GaussianMixtureConfig,
    ) -> Result<GaussianMixtureModel, GaussianMixtureError> {
        Self::fit_weighted(vectors, None, config)
    }
    pub fn fit_weighted(
        vectors: &[MlVector],
        row_weights: Option<&[f64]>,
        config: GaussianMixtureConfig,
    ) -> Result<GaussianMixtureModel, GaussianMixtureError> {
        let n = vectors.len();
        if config.k < 2 {
            return Err(GaussianMixtureError::InvalidK(config.k));
        }
        if config.max_iter == 0 || config.max_iter > MAX_LOCAL_GMM_ITERATIONS {
            return Err(GaussianMixtureError::InvalidIterations(config.max_iter));
        }
        if !config.tol.is_finite() || config.tol < 0.0 {
            return Err(GaussianMixtureError::InvalidTolerance);
        }
        if n == 0 {
            return Err(GaussianMixtureError::EmptyInput);
        }
        if n > MAX_LOCAL_GMM_ROWS {
            return Err(GaussianMixtureError::TooManyRows(n));
        }
        if let Some(w) = row_weights {
            if w.len() != n {
                return Err(GaussianMixtureError::InvalidWeight { row: w.len() });
            }
        }
        let d = vectors[0].size();
        if d == 0 || d > MAX_LOCAL_GMM_DIMENSIONS {
            return Err(GaussianMixtureError::TooManyDimensions(d));
        }
        let cells = n
            .checked_mul(d)
            .and_then(|x| x.checked_mul(config.k))
            .unwrap_or(usize::MAX);
        if cells > MAX_LOCAL_GMM_CELLS {
            return Err(GaussianMixtureError::TooManyCells(cells));
        }
        let mut x = Vec::with_capacity(n);
        let mut weights = Vec::with_capacity(n);
        for (i, v) in vectors.iter().enumerate() {
            if v.size() != d {
                return Err(GaussianMixtureError::DimensionMismatch {
                    row: i,
                    expected: d,
                    actual: v.size(),
                });
            }
            let row = v.to_dense();
            if let Some(j) = row.iter().position(|z| !z.is_finite()) {
                return Err(GaussianMixtureError::InvalidValue { row: i, feature: j });
            }
            let w = row_weights.map_or(1.0, |ws| ws[i]);
            if !w.is_finite() || w < 0.0 {
                return Err(GaussianMixtureError::InvalidWeight { row: i });
            }
            x.push(row);
            weights.push(w);
        }
        let total: f64 = weights.iter().sum();
        if total <= 0.0 {
            return Err(GaussianMixtureError::InvalidWeight { row: 0 });
        }
        let mut rng = config.seed ^ 0x9e3779b97f4a7c15;
        let mut means = Vec::with_capacity(config.k);
        for _ in 0..config.k {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            means.push(x[(rng as usize) % n].clone());
        }
        let mut global = vec![0.0; d];
        for (row, &w) in x.iter().zip(&weights) {
            for j in 0..d {
                global[j] += w * row[j] / total;
            }
        }
        let mut variance = vec![COVARIANCE_FLOOR; d];
        for (row, &w) in x.iter().zip(&weights) {
            for j in 0..d {
                let z = row[j] - global[j];
                variance[j] += w * z * z / total;
            }
        }
        let mut covs = vec![initial_cov(&variance, d, config.covariance); config.k];
        let mut mix = vec![1.0 / config.k as f64; config.k];
        let mut last_ll = f64::NEG_INFINITY;
        let mut iterations = 0;
        for iter in 0..config.max_iter {
            let mut resp = vec![vec![0.0; config.k]; n];
            let mut ll = 0.0;
            for i in 0..n {
                let logs: Vec<f64> = (0..config.k)
                    .map(|c| {
                        Ok(mix[c].max(COVARIANCE_FLOOR).ln()
                            + log_pdf(&x[i], &means[c], &covs[c], d)?)
                    })
                    .collect::<Result<_, GaussianMixtureError>>()?;
                let max = logs.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                let sum: f64 = logs.iter().map(|v| (v - max).exp()).sum();
                if !sum.is_finite() || sum <= 0.0 {
                    return Err(GaussianMixtureError::NonFiniteResult);
                }
                ll += weights[i] * (max + sum.ln());
                for c in 0..config.k {
                    resp[i][c] = (logs[c] - max).exp() / sum;
                }
            }
            let mut nk = vec![0.0; config.k];
            let mut newmeans = vec![vec![0.0; d]; config.k];
            for i in 0..n {
                for c in 0..config.k {
                    let r = weights[i] * resp[i][c];
                    nk[c] += r;
                    for j in 0..d {
                        newmeans[c][j] += r * x[i][j];
                    }
                }
            }
            for c in 0..config.k {
                if nk[c] <= COVARIANCE_FLOOR {
                    return Err(GaussianMixtureError::SingularCovariance);
                }
                for j in 0..d {
                    newmeans[c][j] /= nk[c];
                }
            }
            let mut newcovs = vec![vec![0.0; d * d]; config.k];
            for i in 0..n {
                for c in 0..config.k {
                    let r = weights[i] * resp[i][c] / nk[c];
                    for a in 0..d {
                        let da = x[i][a] - newmeans[c][a];
                        let upto = if config.covariance == GaussianCovariance::Diagonal {
                            a + 1
                        } else {
                            d
                        };
                        for b in 0..upto {
                            newcovs[c][a * d + b] += r * da * (x[i][b] - newmeans[c][b]);
                        }
                    }
                }
            }
            for c in 0..config.k {
                if config.covariance == GaussianCovariance::Diagonal {
                    for a in 0..d {
                        for b in 0..d {
                            if a != b {
                                newcovs[c][a * d + b] = 0.0;
                            }
                        }
                    }
                } else {
                    for a in 0..d {
                        for b in 0..a {
                            newcovs[c][b * d + a] = newcovs[c][a * d + b];
                        }
                    }
                }
                for a in 0..d {
                    newcovs[c][a * d + a] =
                        (newcovs[c][a * d + a] + COVARIANCE_FLOOR).max(COVARIANCE_FLOOR);
                }
            }
            mix = nk.iter().map(|v| v / total).collect();
            means = newmeans;
            covs = newcovs;
            iterations = iter + 1;
            if last_ll.is_finite() && (ll - last_ll).abs() <= config.tol {
                break;
            }
            last_ll = ll;
        }
        Ok(GaussianMixtureModel {
            weights: mix,
            means,
            covariances: covs,
            covariance: config.covariance,
            log_likelihood: last_ll,
            iterations,
        })
    }
}

#[derive(Clone, Debug)]
pub struct GaussianMixtureModel {
    weights: Vec<f64>,
    means: Vec<Vec<f64>>,
    covariances: Vec<Vec<f64>>,
    covariance: GaussianCovariance,
    log_likelihood: f64,
    iterations: usize,
}
impl GaussianMixtureModel {
    pub fn covariance_type(&self) -> GaussianCovariance {
        self.covariance
    }

    pub fn weights(&self) -> &[f64] {
        &self.weights
    }
    pub fn means(&self) -> &[Vec<f64>] {
        &self.means
    }
    /// Covariances in row-major `dimension × dimension` matrices.
    pub fn covariances(&self) -> &[Vec<f64>] {
        &self.covariances
    }
    pub fn log_likelihood(&self) -> f64 {
        self.log_likelihood
    }
    pub fn iterations(&self) -> usize {
        self.iterations
    }
    pub fn predict_probability(&self, vector: &MlVector) -> Result<Vec<f64>, GaussianMixtureError> {
        let x = vector.to_dense();
        let d = self.means[0].len();
        if x.len() != d {
            return Err(GaussianMixtureError::DimensionMismatch {
                row: 0,
                expected: d,
                actual: x.len(),
            });
        }
        if let Some(j) = x.iter().position(|z| !z.is_finite()) {
            return Err(GaussianMixtureError::InvalidValue { row: 0, feature: j });
        }
        let logs: Vec<f64> = (0..self.weights.len())
            .map(|c| {
                Ok(self.weights[c].max(COVARIANCE_FLOOR).ln()
                    + log_pdf(&x, &self.means[c], &self.covariances[c], d)?)
            })
            .collect::<Result<_, GaussianMixtureError>>()?;
        let max = logs.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let mut p: Vec<f64> = logs.iter().map(|v| (v - max).exp()).collect();
        let sum: f64 = p.iter().sum();
        for z in &mut p {
            *z /= sum;
        }
        Ok(p)
    }
    pub fn predict(&self, vector: &MlVector) -> Result<usize, GaussianMixtureError> {
        Ok(self
            .predict_probability(vector)?
            .iter()
            .enumerate()
            .max_by(|a, b| a.1.total_cmp(b.1))
            .map_or(0, |(i, _)| i))
    }
}
fn initial_cov(v: &[f64], d: usize, kind: GaussianCovariance) -> Vec<f64> {
    let mut c = vec![0.0; d * d];
    for i in 0..d {
        c[i * d + i] = v[i].max(COVARIANCE_FLOOR);
    }
    if kind == GaussianCovariance::Full {
        c
    } else {
        c
    }
}
fn log_pdf(x: &[f64], mu: &[f64], cov: &[f64], d: usize) -> Result<f64, GaussianMixtureError> {
    let mut l = vec![0.0; d * d];
    let mut logdet = 0.0;
    for i in 0..d {
        for j in 0..=i {
            let mut s = cov[i * d + j];
            for k in 0..j {
                s -= l[i * d + k] * l[j * d + k];
            }
            if i == j {
                if !s.is_finite() || s <= 0.0 {
                    return Err(GaussianMixtureError::SingularCovariance);
                }
                l[i * d + j] = s.sqrt();
                logdet += 2.0 * l[i * d + j].ln();
            } else {
                l[i * d + j] = s / l[j * d + j];
            }
        }
    }
    let mut y = vec![0.0; d];
    for i in 0..d {
        let mut s = x[i] - mu[i];
        for j in 0..i {
            s -= l[i * d + j] * y[j];
        }
        y[i] = s / l[i * d + i];
    }
    let q: f64 = y.iter().map(|v| v * v).sum();
    Ok(-0.5 * (d as f64 * (2.0 * std::f64::consts::PI).ln() + logdet + q))
}
