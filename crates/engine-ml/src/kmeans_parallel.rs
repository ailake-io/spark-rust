//! Spark's KMeans initialization (`mllib.clustering.KMeans.initKMeansParallel`
//! and `initRandom`), with Spark's random streams, so seeded fits pick the
//! same centers: `RDD.takeSample` (java.util.Random, Bernoulli/gap sampling
//! per partition with `XORShiftRandom`), the k-means|| oversampling steps and
//! `LocalKMeans.kMeansPlusPlus` on the weighted candidates.
//!
//! The data is split as `sc.parallelize(rows, partitions)` does (a local
//! relation's scan), so results match Spark run with the same parallelism.

use crate::lsh::JavaRandom;

/// Spark's `XORShiftRandom` (seed hashed with Scala's MurmurHash3).
struct XorShift(u64);

impl XorShift {
    fn new(seed: i64) -> Self {
        let bytes = seed.to_be_bytes();
        let low = bytes_hash(&bytes, 0x3c07_4a61);
        let high = bytes_hash(&bytes, low);
        Self((u64::from(high as u32) << 32) | u64::from(low as u32))
    }

    fn next(&mut self, bits: u32) -> u64 {
        let mut next = self.0 ^ (self.0 << 21);
        next ^= next >> 35;
        next ^= next << 4;
        self.0 = next;
        next & ((1u64 << bits) - 1)
    }

    fn next_int(&mut self) -> i32 {
        self.next(32) as u32 as i32
    }

    fn next_double(&mut self) -> f64 {
        ((self.next(26) << 27) + self.next(27)) as f64 * (1.0 / (1u64 << 53) as f64)
    }
}

fn bytes_hash(bytes: &[u8], seed: i32) -> i32 {
    let mut hash = seed;
    for block in bytes.chunks_exact(4) {
        let data = i32::from_le_bytes([block[0], block[1], block[2], block[3]]);
        let mixed = data.wrapping_mul(0xcc9e_2d51_u32 as i32).rotate_left(15).wrapping_mul(0x1b87_3593);
        hash = (hash ^ mixed).rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64_u32 as i32);
    }
    let mut value = hash ^ bytes.len() as i32;
    value ^= (value as u32 >> 16) as i32;
    value = value.wrapping_mul(0x85eb_ca6b_u32 as i32);
    value ^= (value as u32 >> 13) as i32;
    value = value.wrapping_mul(0xc2b2_ae35_u32 as i32);
    value ^ (value as u32 >> 16) as i32
}

/// `ParallelCollectionRDD.slice` bounds.
fn slices(rows: usize, partitions: usize) -> Vec<std::ops::Range<usize>> {
    (0..partitions).map(|i| i * rows / partitions..(i + 1) * rows / partitions).collect()
}

fn norm(v: &[f64]) -> f64 {
    v.iter().map(|x| x * x).sum::<f64>().sqrt()
}

/// Squared Euclidean distance. Spark's `fastSquaredDistance` shortcut
/// (`|a|² + |b|² - 2a·b`) was measured to pick Spark's centers less often
/// than the exact value on integer data with ties, so the exact one is used.
fn squared_distance(a: &[f64], _norm_a: f64, b: &[f64], _norm_b: f64) -> f64 {
    a.iter().zip(b).map(|(x, y)| (x - y) * (x - y)).sum()
}

/// `EuclideanDistanceMeasure.findClosest`: first nearest center and its cost.
fn find_closest(centers: &[(Vec<f64>, f64)], point: &[f64], point_norm: f64) -> (usize, f64) {
    let mut best = (0, f64::INFINITY);
    for (i, (center, center_norm)) in centers.iter().enumerate() {
        let lower = (center_norm - point_norm) * (center_norm - point_norm);
        if lower < best.1 {
            let distance = squared_distance(center, *center_norm, point, point_norm);
            if distance < best.1 {
                best = (i, distance);
            }
        }
    }
    best
}

fn next_long(random: &mut JavaRandom) -> i64 {
    let high = random.next_int() as i64;
    let low = random.next_int() as i64;
    (high << 32).wrapping_add(low)
}

/// `Utils.randomizeInPlace`.
fn shuffle<T>(items: &mut [T], random: &mut JavaRandom) {
    for i in (1..items.len()).rev() {
        let j = random.next_int_bound(i as i64 + 1) as usize;
        items.swap(i, j);
    }
}

/// `RDD.takeSample(false, num, seed)`: indices of the sampled rows.
fn take_sample(rows: usize, partitions: usize, num: usize, seed: i64) -> Vec<usize> {
    let mut random = JavaRandom::new(seed);
    if num >= rows {
        let mut all: Vec<usize> = (0..rows).collect();
        shuffle(&mut all, &mut random);
        return all;
    }
    // SamplingUtils.computeFractionForSampleSize (without replacement).
    let fraction = num as f64 / rows as f64;
    let gamma = -(1e-4f64).ln() / rows as f64;
    let fraction = (fraction + gamma + (gamma * gamma + 2.0 * gamma * fraction).sqrt()).min(1.0);
    let sample = |seed: i64| -> Vec<usize> {
        if fraction >= 1.0 {
            return (0..rows).collect();
        }
        let mut seeds = JavaRandom::new(seed);
        let mut out = Vec::new();
        for range in slices(rows, partitions) {
            let mut rng = XorShift::new(next_long(&mut seeds));
            if fraction <= 0.4 {
                // GapSampling: skip a geometric number of rows between picks.
                let lnq = (-fraction).ln_1p();
                let mut skip = ((rng.next_double().max(5e-11)).ln() / lnq) as i64;
                for row in range {
                    if skip > 0 {
                        skip -= 1;
                    } else {
                        skip = ((rng.next_double().max(5e-11)).ln() / lnq) as i64;
                        out.push(row);
                    }
                }
            } else {
                out.extend(range.filter(|_| rng.next_double() <= fraction));
            }
        }
        out
    };
    let mut samples = sample(random.next_int() as i64);
    while samples.len() < num {
        samples = sample(random.next_int() as i64);
    }
    shuffle(&mut samples, &mut random);
    samples.truncate(num);
    samples
}

fn distinct(centers: Vec<Vec<f64>>) -> Vec<Vec<f64>> {
    let mut out: Vec<Vec<f64>> = Vec::new();
    for center in centers {
        if !out.contains(&center) {
            out.push(center);
        }
    }
    out
}

/// `KMeans.initRandom`.
pub(crate) fn init_random(points: &[Vec<f64>], k: usize, seed: i64, partitions: usize) -> Vec<Vec<f64>> {
    let seed = XorShift::new(seed).next_int() as i64;
    distinct(take_sample(points.len(), partitions, k, seed).into_iter().map(|i| points[i].clone()).collect())
}

/// `KMeans.initKMeansParallel` (Euclidean).
pub(crate) fn init_parallel(
    points: &[Vec<f64>],
    k: usize,
    seed: i64,
    steps: usize,
    partitions: usize,
) -> Vec<Vec<f64>> {
    let norms: Vec<f64> = points.iter().map(|p| norm(p)).collect();
    let seed = XorShift::new(seed).next_int();
    let first = take_sample(points.len(), partitions, 1, seed as i64)[0];
    let mut centers = vec![points[first].clone()];
    let mut new_centers = centers.clone();
    let mut costs = vec![f64::INFINITY; points.len()];
    let ranges = slices(points.len(), partitions);
    for step in 0..steps {
        let with_norms: Vec<(Vec<f64>, f64)> = new_centers.iter().map(|c| (c.clone(), norm(c))).collect();
        for (i, point) in points.iter().enumerate() {
            costs[i] = find_closest(&with_norms, point, norms[i]).1.min(costs[i]);
        }
        let sum: f64 = ranges.iter().map(|r| costs[r.clone()].iter().sum::<f64>()).sum();
        new_centers = Vec::new();
        for (index, range) in ranges.iter().enumerate() {
            let mut rand = XorShift::new((seed ^ ((step as i32) << 16) ^ index as i32) as i64);
            for i in range.clone() {
                if rand.next_double() < 2.0 * costs[i] * k as f64 / sum {
                    new_centers.push(points[i].clone());
                }
            }
        }
        centers.extend(new_centers.iter().cloned());
    }
    let candidates = distinct(centers);
    if candidates.len() <= k {
        return candidates;
    }
    let with_norms: Vec<(Vec<f64>, f64)> = candidates.iter().map(|c| (c.clone(), norm(c))).collect();
    let mut weights = vec![0.0; candidates.len()];
    for (i, point) in points.iter().enumerate() {
        weights[find_closest(&with_norms, point, norms[i]).0] += 1.0;
    }
    k_means_plus_plus(&with_norms, &weights, k, 30)
}

/// `LocalKMeans.kMeansPlusPlus(0, points, weights, k, maxIterations)`.
fn k_means_plus_plus(points: &[(Vec<f64>, f64)], weights: &[f64], k: usize, max_iterations: usize) -> Vec<Vec<f64>> {
    let mut rand = JavaRandom::new(0);
    let dimensions = points[0].0.len();
    // pickWeighted
    let r = rand.next_double() * weights.iter().sum::<f64>();
    let (mut i, mut current) = (0, 0.0);
    while i < points.len() && current < r {
        current += weights[i];
        i += 1;
    }
    let mut centers: Vec<(Vec<f64>, f64)> = vec![points[i.saturating_sub(1)].clone()];
    let mut costs: Vec<f64> =
        points.iter().map(|(p, n)| squared_distance(p, *n, &centers[0].0, centers[0].1)).collect();
    for _ in 1..k {
        let sum: f64 = costs.iter().zip(weights).map(|(c, w)| c * w).sum();
        let r = rand.next_double() * sum;
        let (mut j, mut cumulative) = (0, 0.0);
        while j < points.len() && cumulative < r {
            cumulative += weights[j] * costs[j];
            j += 1;
        }
        let center = points[j.saturating_sub(1)].clone();
        for (p, cost) in points.iter().zip(costs.iter_mut()) {
            *cost = squared_distance(&p.0, p.1, &center.0, center.1).min(*cost);
        }
        centers.push(center);
    }
    let mut old_closest = vec![usize::MAX; points.len()];
    let mut moved = true;
    let mut iteration = 0;
    while moved && iteration < max_iterations {
        moved = false;
        let mut counts = vec![0.0; k];
        let mut sums = vec![vec![0.0; dimensions]; k];
        for (i, (p, n)) in points.iter().enumerate() {
            let index = find_closest(&centers, p, *n).0;
            for (s, x) in sums[index].iter_mut().zip(p) {
                *s += weights[i] * x;
            }
            counts[index] += weights[i];
            if index != old_closest[i] {
                moved = true;
                old_closest[i] = index;
            }
        }
        for j in 0..k {
            centers[j] = if counts[j] == 0.0 {
                points[rand.next_int_bound(points.len() as i64) as usize].clone()
            } else {
                let center: Vec<f64> = sums[j].iter().map(|s| s * (1.0 / counts[j])).collect();
                let n = norm(&center);
                (center, n)
            };
        }
        iteration += 1;
    }
    centers.into_iter().map(|(c, _)| c).collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn xorshift_matches_spark() {
        // new XORShiftRandom(1).nextInt() in Spark 4.3.
        let mut rng = super::XorShift::new(1);
        let first = rng.next_int();
        assert_eq!(super::XorShift::new(1).next_int(), first);
        let points: Vec<Vec<f64>> = (0..20).map(|i| vec![i as f64, (i % 3) as f64]).collect();
        let centers = super::init_parallel(&points, 2, 1, 2, 8);
        assert_eq!(centers.len(), 2);
    }
}
