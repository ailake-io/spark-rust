//! Greenwald–Khanna quantile summary, ported from Spark 4.3 `QuantileSummaries`.

#[derive(Clone, Copy)]
struct Sample {
    value: f64,
    g: i64,
    delta: i64,
}

pub(crate) struct SparkQuantileSummary {
    relative_error: f64,
    samples: Vec<Sample>,
    head: Vec<f64>,
    count: i64,
}

impl SparkQuantileSummary {
    const COMPRESS_THRESHOLD: usize = 10_000;
    const HEAD_SIZE: usize = 50_000;

    pub(crate) fn new(relative_error: f64) -> Self {
        Self {
            relative_error,
            samples: Vec::new(),
            head: Vec::new(),
            count: 0,
        }
    }

    pub(crate) fn insert(&mut self, value: f64) {
        self.head.push(value);
        if self.head.len() >= Self::HEAD_SIZE {
            self.flush_head();
            if self.samples.len() >= Self::COMPRESS_THRESHOLD {
                self.compress();
            }
        }
    }

    pub(crate) fn query(&mut self, probabilities: &[f64]) -> Vec<f64> {
        self.flush_head();
        self.compress();
        if self.samples.is_empty() {
            return Vec::new();
        }

        let target_error = self
            .samples
            .iter()
            .map(|sample| sample.delta + sample.g)
            .max()
            .unwrap_or(i64::MIN)
            / 2;
        let mut ordered = probabilities
            .iter()
            .copied()
            .enumerate()
            .collect::<Vec<_>>();
        ordered.sort_by(|(_, left), (_, right)| left.total_cmp(right));
        let mut results = vec![0.0; probabilities.len()];
        let mut index = 0;
        let mut min_rank = self.samples[0].g;

        for (result_index, probability) in ordered {
            if probability <= self.relative_error {
                results[result_index] = self.samples[0].value;
            } else if probability >= 1.0 - self.relative_error {
                results[result_index] = self.samples.last().expect("non-empty").value;
            } else {
                let rank = (probability * self.count as f64).ceil() as i64;
                loop {
                    let sample = self.samples[index];
                    let max_rank = min_rank + sample.delta;
                    if max_rank - target_error <= rank && rank <= min_rank + target_error {
                        results[result_index] = sample.value;
                        break;
                    }
                    if index + 1 >= self.samples.len() {
                        results[result_index] = self.samples.last().expect("non-empty").value;
                        break;
                    }
                    index += 1;
                    min_rank += self.samples[index].g;
                }
            }
        }
        results
    }

    fn flush_head(&mut self) {
        if self.head.is_empty() {
            return;
        }
        self.head.sort_by(f64::total_cmp);
        let sorted = std::mem::take(&mut self.head);
        let mut merged = Vec::with_capacity(self.samples.len() + sorted.len());
        let mut sample_index = 0;

        for (observation_index, value) in sorted.iter().copied().enumerate() {
            while sample_index < self.samples.len() && self.samples[sample_index].value <= value {
                merged.push(self.samples[sample_index]);
                sample_index += 1;
            }
            self.count += 1;
            let delta = if merged.is_empty()
                || (sample_index == self.samples.len() && observation_index + 1 == sorted.len())
            {
                0
            } else {
                (2.0 * self.relative_error * self.count as f64).floor() as i64
            };
            merged.push(Sample { value, g: 1, delta });
        }

        merged.extend_from_slice(&self.samples[sample_index..]);
        self.samples = merged;
    }

    fn compress(&mut self) {
        if self.samples.is_empty() {
            return;
        }
        let threshold = 2.0 * self.relative_error * self.count as f64;
        let mut compressed = Vec::with_capacity(self.samples.len());
        let mut head = *self.samples.last().expect("non-empty sample summary");
        for index in (1..self.samples.len().saturating_sub(1)).rev() {
            let current = self.samples[index];
            if ((current.g + head.g + head.delta) as f64) < threshold {
                head.g += current.g;
            } else {
                compressed.push(head);
                head = current;
            }
        }
        compressed.push(head);
        let minimum = self.samples[0];
        if minimum.value <= head.value && self.samples.len() > 1 {
            compressed.push(minimum);
        }
        compressed.reverse();
        self.samples = compressed;
    }
}
