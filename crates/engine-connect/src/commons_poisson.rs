//! Apache Commons Math 3.6.1 `PoissonDistribution(mean).sample()` over its
//! default `Well19937c` generator, as Spark's `PoissonSampler` draws
//! (sampling with replacement above the gap-sampling fraction).

const R: usize = 624;
const M1: usize = 70;
const M2: usize = 179;
const M3: usize = 449;

/// `org.apache.commons.math3.random.Well19937c`.
pub(crate) struct Well19937c {
    v: Vec<u32>,
    index: usize,
}

impl Well19937c {
    pub(crate) fn new(seed: i64) -> Self {
        let mut v = vec![0_u32; R];
        // setSeed(long) -> setSeed(int[] { high, low }), then the
        // generator's linear recurrence fills the rest.
        v[0] = (seed as u64 >> 32) as u32;
        v[1] = seed as u32;
        for i in 2..R {
            let l = i64::from(v[i - 2] as i32);
            v[i] = (1_812_433_253_i64.wrapping_mul(l ^ (l >> 30)).wrapping_add(i as i64) & 0xffff_ffff) as u32;
        }
        Self { v, index: 0 }
    }

    fn next(&mut self, bits: u32) -> u32 {
        let index = self.index;
        let rm1 = (index + R - 1) % R;
        let rm2 = (index + R - 2) % R;
        let v0 = self.v[index];
        let vm1 = self.v[(index + M1) % R];
        let vm2 = self.v[(index + M2) % R];
        let vm3 = self.v[(index + M3) % R];
        let z0 = (0x8000_0000 & self.v[rm1]) ^ (0x7FFF_FFFF & self.v[rm2]);
        let z1 = (v0 ^ (v0 << 25)) ^ (vm1 ^ (vm1 >> 27));
        let z2 = (vm2 >> 9) ^ (vm3 ^ (vm3 >> 1));
        let z3 = z1 ^ z2;
        let mut z4 = z0 ^ (z1 ^ (z1 << 9)) ^ (z2 ^ (z2 << 21)) ^ (z3 ^ (z3 >> 21));
        self.v[index] = z3;
        self.v[rm1] = z4;
        self.v[rm2] &= 0x8000_0000;
        self.index = rm1;
        z4 ^= (z4 << 7) & 0xe46e_1700;
        z4 ^= (z4 << 15) & 0x9b86_8000;
        z4 >> (32 - bits)
    }

    /// `BitsStreamGenerator.nextDouble`.
    pub(crate) fn next_double(&mut self) -> f64 {
        let high = u64::from(self.next(26)) << 26;
        let low = u64::from(self.next(26));
        (high | low) as f64 * f64::powi(2.0, -52)
    }
}

/// `PoissonDistribution(mean)` reseeded with `seed`; `sample()` for means
/// below 40 (Spark samples fractions well under that).
pub(crate) struct Poisson {
    mean: f64,
    random: Well19937c,
}

impl Poisson {
    pub(crate) fn new(mean: f64, seed: i64) -> Option<Self> {
        (mean > 0.0 && mean < 40.0).then(|| Self { mean, random: Well19937c::new(seed) })
    }

    pub(crate) fn sample(&mut self) -> usize {
        let p = (-self.mean).exp();
        let mut n = 0_usize;
        let mut r = 1.0_f64;
        while (n as f64) < 1000.0 * self.mean {
            r *= self.random.next_double();
            if r >= p {
                n += 1;
            } else {
                return n;
            }
        }
        n
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Values printed by commons-math3-3.6.1 (Spark 4.3.0's jar).
    #[test]
    fn matches_commons_math() {
        let mut well = Well19937c::new(0);
        let values: Vec<f64> = (0..4).map(|_| well.next_double()).collect();
        assert_eq!(values, [0.7432416673360078, 0.5918164732033864, 0.35784127141869404, 0.5273681638753982]);
        let draws = |mean: f64, seed: i64| {
            let mut poisson = Poisson::new(mean, seed).unwrap();
            (0..20).map(|_| poisson.sample()).collect::<Vec<_>>()
        };
        assert_eq!(draws(0.5, 0), [1, 0, 0, 1, 0, 0, 0, 0, 2, 1, 1, 0, 0, 0, 0, 0, 1, 1, 0, 1]);
        assert_eq!(draws(3.7, 0), [5, 3, 7, 2, 2, 3, 4, 3, 8, 7, 5, 2, 2, 2, 2, 4, 1, 4, 2, 2]);
        assert_eq!(draws(3.7, -7), [3, 2, 3, 5, 5, 4, 3, 4, 2, 8, 1, 2, 6, 7, 7, 3, 2, 2, 3, 3]);
        assert_eq!(draws(1.0, 1_234_567_890_123), [1, 0, 0, 1, 2, 3, 2, 0, 0, 0, 1, 1, 1, 3, 0, 0, 1, 1, 1, 2]);
        let mut well = Well19937c::new(-7);
        assert_eq!(well.next_double(), 0.3000638177173196);
    }
}
