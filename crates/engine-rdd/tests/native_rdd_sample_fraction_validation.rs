use engine_rdd::{Rdd, RddError};

#[test]
fn sample_rejects_negative_fraction_even_inside_sampler_rounding_tolerance() {
    let source = Rdd::parallelize(vec![1, 2, 3], 2).expect("source RDD");

    for with_replacement in [false, true] {
        for fraction in [-f64::EPSILON, -5e-7, -1e-6] {
            assert_eq!(
                source.sample(with_replacement, fraction, 0).err(),
                Some(RddError::InvalidSamplingFraction),
                "fraction {fraction} should be rejected with_replacement={with_replacement}"
            );
        }
    }
}

#[test]
fn sample_keeps_spark_bernoulli_upper_rounding_tolerance() {
    let source = Rdd::parallelize(vec![1, 2, 3], 2).expect("source RDD");

    let sample = source
        .sample(false, 1.0 + 5e-7, 0)
        .expect("Spark BernoulliSampler accepts its upper rounding tolerance");
    assert_eq!(sample.collect().expect("sample values"), vec![1, 2, 3]);
    assert_eq!(
        source.sample(false, 1.0 + 2e-6, 0).err(),
        Some(RddError::InvalidSamplingFraction)
    );
}
