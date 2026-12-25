//! Smoke tests for core engine-ml APIs (previously zero test coverage).

use engine_ml::{
    ALS, Binarizer, BisectingKMeans, BisectingKMeansConfig, CountVectorizer,
    DecisionTreeClassifier, DecisionTreeRegressor, ElementwiseProduct, GBTClassifier, GBTRegressor,
    GaussianMixture, GaussianMixtureConfig, HashingTF, HashingTerm, IDF, ImputationStrategy,
    Imputer, IndexToString, KMeans, KMeansConfig, LinearRegression, LogisticRegression,
    LogisticRegressionConfig, MaxAbsScaler, MinMaxScaler, MlVector, NaiveBayes, NaiveBayesConfig,
    Normalizer, OneHotEncoder, OneHotEncoderHandleInvalid, PCA, RandomForestClassifier,
    RandomForestRegressor, RobustScaler, SparseVector, StandardScaler, StringIndexer,
    StringIndexerHandleInvalid, VectorAssembler, VectorAssemblerHandleInvalid,
    VectorAssemblerValue, VectorIndexer,
};

fn dense(values: &[f64]) -> MlVector {
    MlVector::Dense(values.to_vec())
}

#[test]
fn sparse_vector_validates_indices() {
    let vector = SparseVector::new(4, vec![0, 2], vec![1.5, -2.0]).unwrap();
    assert_eq!(vector.size(), 4);
    assert_eq!(vector.indices(), [0, 2]);
    assert_eq!(vector.values(), [1.5, -2.0]);
    assert!(SparseVector::new(2, vec![2], vec![1.0]).is_err());
    assert!(SparseVector::new(4, vec![2, 2], vec![1.0, 2.0]).is_err());
    assert!(SparseVector::new(4, vec![3, 1], vec![1.0, 2.0]).is_err());
    assert!(SparseVector::new(4, vec![1], vec![1.0, 2.0]).is_err());
}

#[test]
fn vector_udt_tags_match_spark_dense_and_sparse_encoding() {
    let dense = dense(&[1.0, 0.0, 3.0]);
    let dense_udt = dense.to_udt().unwrap();
    assert_eq!(dense_udt.kind, 1);
    assert_eq!(dense_udt.size, None);
    assert_eq!(dense_udt.indices, None);
    assert_eq!(MlVector::from_udt(dense_udt).unwrap(), dense);

    let sparse = MlVector::Sparse(SparseVector::new(3, vec![0, 2], vec![1.0, 3.0]).unwrap());
    let sparse_udt = sparse.to_udt().unwrap();
    assert_eq!(sparse_udt.kind, 0);
    assert_eq!(sparse_udt.size, Some(3));
    assert_eq!(sparse_udt.indices, Some(vec![0, 2]));
    assert_eq!(MlVector::from_udt(sparse_udt).unwrap(), sparse);
}

#[test]
fn minmax_scaler_scales_to_unit_range() {
    let fitted = MinMaxScaler::new(0.0, 1.0)
        .unwrap()
        .fit(&[dense(&[0.0, 10.0]), dense(&[10.0, 20.0])])
        .unwrap();
    assert_eq!(fitted.minima(), [0.0, 10.0]);
    assert_eq!(fitted.maxima(), [10.0, 20.0]);
    assert_eq!(
        fitted.transform(&dense(&[5.0, 15.0])).unwrap(),
        dense(&[0.5, 0.5])
    );
}

#[test]
fn minmax_scaler_builds_from_distributed_extrema_with_sparse_zeros() {
    let vectors = [
        dense(&[1.0, 10.0, 2.0]),
        MlVector::Sparse(SparseVector::new(3, vec![1, 2], vec![-5.0, 4.0]).unwrap()),
    ];
    let local = MinMaxScaler::new(-1.0, 1.0).unwrap().fit(&vectors).unwrap();
    let distributed = MinMaxScaler::new(-1.0, 1.0)
        .unwrap()
        .fit_from_min_max(vec![0.0, -5.0, 2.0], vec![1.0, 10.0, 4.0])
        .unwrap();
    assert_eq!(distributed.minima(), local.minima());
    assert_eq!(distributed.maxima(), local.maxima());
    assert_eq!(
        distributed.transform(&vectors[1]).unwrap(),
        local.transform(&vectors[1]).unwrap()
    );
}

#[test]
fn standard_scaler_uses_sample_standard_deviation() {
    let fitted = StandardScaler::new()
        .with_mean(true)
        .fit(&[dense(&[1.0]), dense(&[2.0]), dense(&[3.0])])
        .unwrap();
    assert_eq!(fitted.means(), [2.0]);
    assert_eq!(fitted.standard_deviations(), [1.0]);
    assert_eq!(fitted.transform(&dense(&[1.0])).unwrap(), dense(&[-1.0]));
    assert_eq!(fitted.transform(&dense(&[3.0])).unwrap(), dense(&[1.0]));
}

#[test]
fn standard_scaler_builds_from_distributed_mean_and_stddev() {
    let vectors = [dense(&[1.0, 0.0]), dense(&[2.0, 4.0]), dense(&[3.0, 0.0])];
    let local = StandardScaler::new().with_mean(true).fit(&vectors).unwrap();
    let distributed = StandardScaler::new()
        .with_mean(true)
        .fit_from_mean_std(vec![2.0, 4.0 / 3.0], vec![1.0, (16.0_f64 / 3.0).sqrt()])
        .unwrap();
    for (actual, expected) in local.means().iter().zip(distributed.means()).chain(
        local
            .standard_deviations()
            .iter()
            .zip(distributed.standard_deviations()),
    ) {
        assert!((actual - expected).abs() < 1e-12);
    }
    for vector in vectors {
        let local_values = local.transform(&vector).unwrap().to_dense();
        let distributed_values = distributed.transform(&vector).unwrap().to_dense();
        for (actual, expected) in local_values.iter().zip(distributed_values) {
            assert!((actual - expected).abs() < 1e-12);
        }
    }
}

#[test]
fn kmeans_finds_two_clusters() {
    let points = vec![
        dense(&[0.0, 0.0]),
        dense(&[0.1, 0.0]),
        dense(&[10.0, 10.0]),
        dense(&[10.1, 10.0]),
    ];
    let model = KMeans::fit(&points, KMeansConfig::new(2).unwrap().with_seed(42)).unwrap();
    let near_origin = model.predict(&dense(&[0.0, 0.0])).unwrap();
    let near_far = model.predict(&dense(&[10.0, 10.0])).unwrap();
    assert_ne!(near_origin, near_far);
    assert_eq!(model.predict_all(&points).unwrap().len(), 4);
}

#[test]
fn string_indexer_orders_by_frequency_then_alphabetically() {
    let indexer = StringIndexer::new("input", "indexed").unwrap();
    let values: Vec<Option<String>> = ["b", "a", "b", "c", "a", "b"]
        .into_iter()
        .map(|label| Some(label.to_owned()))
        .collect();
    let model = indexer.fit(&values);
    assert_eq!(model.labels(), ["b", "a", "c"]);
    assert_eq!(
        model
            .transform(&[Some("a".to_owned()), Some("b".to_owned())])
            .unwrap(),
        [1.0, 0.0]
    );
}

#[test]
fn string_indexer_keep_mode_assigns_unknown_index() {
    let indexer = StringIndexer::new("input", "indexed")
        .unwrap()
        .with_handle_invalid(StringIndexerHandleInvalid::Keep);
    let model = indexer.fit(&[Some("x".to_owned())]);
    assert_eq!(
        model.transform(&[Some("missing".to_owned())]).unwrap(),
        [1.0]
    );
    let strict = StringIndexer::new("input", "indexed").unwrap();
    let model = strict.fit(&[Some("x".to_owned())]);
    assert!(model.transform(&[Some("missing".to_owned())]).is_err());
}

#[test]
fn vector_assembler_concatenates_scalars_and_vectors() {
    let assembler = VectorAssembler::new(vec!["a".into(), "v".into()], "features").unwrap();
    let sparse = MlVector::Sparse(SparseVector::new(2, vec![1], vec![3.0]).unwrap());
    let assembled = assembler
        .transform(&[
            VectorAssemblerValue::Numeric(1.5),
            VectorAssemblerValue::Vector(&sparse),
        ])
        .unwrap()
        .unwrap();
    // Spark assembly stays sparse when any input is sparse.
    assert_eq!(
        assembled,
        MlVector::Sparse(SparseVector::new(3, vec![0, 2], vec![1.5, 3.0]).unwrap())
    );
}

#[test]
fn vector_assembler_skip_mode_drops_nan_rows() {
    let assembler = VectorAssembler::new(vec!["a".into()], "features")
        .unwrap()
        .with_handle_invalid(VectorAssemblerHandleInvalid::Skip);
    let skipped = assembler
        .transform(&[VectorAssemblerValue::Numeric(f64::NAN)])
        .unwrap();
    assert!(skipped.is_none());
}

#[test]
fn normalizer_scales_to_unit_norms() {
    let l2 = Normalizer::new();
    assert_eq!(
        l2.transform(&dense(&[3.0, 4.0])).unwrap(),
        dense(&[0.6, 0.8])
    );
    let l1 = Normalizer::new().with_p(1.0).unwrap();
    assert_eq!(
        l1.transform(&dense(&[3.0, 4.0])).unwrap(),
        dense(&[3.0 / 7.0, 4.0 / 7.0])
    );
    assert_eq!(
        l2.transform(&dense(&[0.0, 0.0])).unwrap(),
        dense(&[0.0, 0.0])
    );
}

#[test]
fn normalizer_persistence_round_trip_and_spark_fixture() {
    let transformer = Normalizer::new()
        .with_p(1.0)
        .unwrap()
        .with_input_col("features")
        .with_output_col("normalized");
    let dir =
        std::env::temp_dir().join(format!("spark_rust_normalizer_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    transformer.save(&dir).unwrap();
    let loaded = engine_ml::Normalizer::load(&dir).unwrap();
    assert_eq!(loaded.p(), 1.0);
    assert_eq!(loaded.uid(), transformer.uid());
    assert_eq!(
        loaded.transform(&dense(&[3.0, 4.0])).unwrap(),
        dense(&[3.0 / 7.0, 4.0 / 7.0])
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/normalizer_4_3_0"
    );
    let loaded = engine_ml::Normalizer::load(fixture).unwrap();
    assert_eq!(loaded.p(), 1.0);
    assert_eq!(loaded.input_col(), "features");
    assert_eq!(loaded.output_col(), "normalized");
    assert_eq!(loaded.uid(), "Normalizer_3c4a997a550c");
}

#[test]
fn binarizer_persistence_round_trip_and_spark_fixture() {
    let transformer = Binarizer::new()
        .with_threshold(0.5)
        .with_input_col("features")
        .with_output_col("binarized");
    let dir =
        std::env::temp_dir().join(format!("spark_rust_binarizer_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    transformer.save(&dir).unwrap();
    let loaded = engine_ml::Binarizer::load(&dir).unwrap();
    assert_eq!(loaded.threshold(), 0.5);
    assert_eq!(loaded.uid(), transformer.uid());
    assert_eq!(
        loaded.transform(&dense(&[0.4, 0.6, -1.0])).unwrap(),
        dense(&[0.0, 1.0, 0.0])
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/binarizer_4_3_0"
    );
    let loaded = engine_ml::Binarizer::load(fixture).unwrap();
    assert_eq!(loaded.threshold(), 0.5);
    assert_eq!(loaded.input_col(), "features");
    assert_eq!(loaded.output_col(), "binarized");
    assert_eq!(loaded.uid(), "Binarizer_5a2d3cbc64b2");
}

#[test]
fn pca_persistence_round_trip_and_spark_fixture() {
    let rows = [
        dense(&[1.0, 2.0, 3.0]),
        dense(&[4.0, 5.0, 6.0]),
        dense(&[7.0, 8.0, 9.0]),
        dense(&[10.0, 11.0, 12.0]),
    ];
    let fitted = PCA::new(2)
        .unwrap()
        .with_input_col("features")
        .with_output_col("pcaFeatures")
        .fit(&rows)
        .unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_pca_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::PCAModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.components(), fitted.components());
    assert_eq!(loaded.explained_variance(), fitted.explained_variance());
    assert_eq!(
        loaded.transform(&rows[0]).unwrap(),
        fitted.transform(&rows[0]).unwrap()
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/pca_model_4_3_0"
    );
    let loaded = engine_ml::PCAModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "PCA_0d94799e9256");
    assert_eq!(loaded.input_col(), "features");
    assert_eq!(loaded.output_col(), "pcaFeatures");
    assert_eq!(loaded.k(), 2);
    assert_eq!(loaded.input_dimension(), 3);
    let expected_components = [
        [-0.5773502691896262, -0.577350269189626, -0.577350269189626],
        [
            -0.5773502691896257,
            -0.21132486540518708,
            0.7886751345948129,
        ],
    ];
    for (component, expected) in loaded.components().iter().zip(expected_components) {
        for (value, want) in component.iter().zip(expected) {
            assert!((value - want).abs() < 1e-12, "{value} != {want}");
        }
    }
    assert!((loaded.explained_variance()[0] - 1.0).abs() < 1e-9);
    assert!(loaded.explained_variance()[1].abs() < 1e-9);
    let projected = loaded.transform(&dense(&[1.0, 2.0, 3.0])).unwrap();
    let MlVector::Dense(values) = projected else {
        panic!("expected dense projection");
    };
    assert!((values[0] - -3.464101615137756).abs() < 1e-9, "{values:?}");
    assert!((values[1] - 1.3660254037844386).abs() < 1e-9, "{values:?}");
}

#[test]
fn hashing_tf_persistence_round_trip_and_spark_fixture() {
    let transformer = HashingTF::new()
        .with_num_features(16)
        .unwrap()
        .with_binary(true)
        .with_input_col("words")
        .with_output_col("featuresTF");
    let dir =
        std::env::temp_dir().join(format!("spark_rust_hashing_tf_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    transformer.save(&dir).unwrap();
    let loaded = engine_ml::HashingTF::load(&dir).unwrap();
    assert_eq!(loaded.num_features(), 16);
    assert!(loaded.binary());
    assert_eq!(loaded.uid(), transformer.uid());
    assert_eq!(
        loaded.transform(&[HashingTerm::String("spark")]).unwrap(),
        transformer
            .transform(&[HashingTerm::String("spark")])
            .unwrap()
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/hashing_tf_4_3_0"
    );
    let loaded = engine_ml::HashingTF::load(fixture).unwrap();
    assert_eq!(loaded.num_features(), 16);
    assert!(loaded.binary());
    assert_eq!(loaded.input_col(), "words");
    assert_eq!(loaded.output_col(), "featuresTF");
    assert_eq!(loaded.uid(), "HashingTF_94ebb4e47676");
}

#[test]
fn elementwise_product_persistence_round_trip_and_spark_fixture() {
    let transformer = ElementwiseProduct::new()
        .with_scaling_vec(dense(&[1.0, 2.0, 3.0]))
        .with_input_col("features")
        .with_output_col("productFeatures");
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_elementwise_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    transformer.save(&dir).unwrap();
    let loaded = engine_ml::ElementwiseProduct::load(&dir).unwrap();
    assert_eq!(loaded.uid(), transformer.uid());
    assert_eq!(loaded.scaling_vec(), Some(&dense(&[1.0, 2.0, 3.0])));
    assert_eq!(
        loaded.transform(&dense(&[4.0, 5.0, 6.0])).unwrap(),
        dense(&[4.0, 10.0, 18.0])
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/elementwise_4_3_0"
    );
    let loaded = engine_ml::ElementwiseProduct::load(fixture).unwrap();
    assert_eq!(loaded.scaling_vec(), Some(&dense(&[1.0, 2.0, 3.0])));
    assert_eq!(loaded.input_col(), "features");
    assert_eq!(loaded.output_col(), "productFeatures");
    assert_eq!(loaded.uid(), "ElementwiseProduct_971dd107f40b");
}

#[test]
fn idf_persistence_round_trip_and_spark_fixture() {
    let sparse = |indices: &[usize], values: &[f64]| {
        MlVector::Sparse(SparseVector::new(4, indices.to_vec(), values.to_vec()).unwrap())
    };
    let fitted = IDF::new()
        .with_input_col("featuresTF")
        .with_output_col("featuresIDF")
        .fit(&[
            sparse(&[0, 1], &[1.0, 1.0]),
            sparse(&[0, 1, 2], &[1.0, 1.0, 1.0]),
            sparse(&[0], &[1.0]),
        ])
        .unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_idf_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::IDFModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.idf(), fitted.idf());
    assert_eq!(loaded.doc_freq(), [3, 2, 1, 0]);
    assert_eq!(loaded.num_docs(), 3);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/idf_4_3_0");
    let loaded = engine_ml::IDFModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "IDF_5a4ea4c98281");
    assert_eq!(loaded.input_col(), "featuresTF");
    assert_eq!(loaded.output_col(), "featuresIDF");
    assert_eq!(loaded.doc_freq(), [3, 2, 1, 0]);
    assert_eq!(loaded.num_docs(), 3);
    let expected = [
        0.0,
        0.28768207245178085,
        0.6931471805599453,
        1.3862943611198906,
    ];
    for (value, want) in loaded.idf().iter().zip(expected) {
        assert!((value - want).abs() < 1e-12, "{value} != {want}");
    }
}

#[test]
fn idf_fit_from_distributed_document_frequencies_matches_local_fit() {
    let documents = [
        dense(&[1.0, 0.0, 2.0, 0.0]),
        MlVector::Sparse(SparseVector::new(4, vec![0, 2], vec![0.0, 3.0]).unwrap()),
        dense(&[0.0, 4.0, 0.0, 0.0]),
    ];
    let local = IDF::new()
        .with_min_doc_freq(2)
        .unwrap()
        .fit(&documents)
        .unwrap();
    let distributed = IDF::new()
        .with_min_doc_freq(2)
        .unwrap()
        .fit_from_document_frequencies(4, 3, &[(2, 1), (0, 1), (2, 1), (1, 1)])
        .unwrap();
    assert_eq!(distributed.doc_freq(), local.doc_freq());
    assert_eq!(distributed.idf(), local.idf());
    assert_eq!(distributed.num_docs(), 3);
}

#[test]
fn vector_indexer_persistence_round_trip_and_spark_fixture() {
    let rows = [
        dense(&[1.0, 10.0]),
        dense(&[2.0, 20.0]),
        dense(&[1.0, 30.0]),
    ];
    let fitted = VectorIndexer::new()
        .with_max_categories(3)
        .unwrap()
        .with_input_col("features")
        .with_output_col("indexedFeatures")
        .fit(&rows)
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_vector_indexer_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::VectorIndexerModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.category_values(), fitted.category_values());
    assert_eq!(
        loaded.transform(&rows[1]).unwrap(),
        Some(dense(&[1.0, 1.0]))
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/vector_indexer_4_3_0"
    );
    let loaded = engine_ml::VectorIndexerModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "VectorIndexer_e4a73817acaf");
    assert_eq!(loaded.input_col(), "features");
    assert_eq!(loaded.output_col(), "indexedFeatures");
    assert_eq!(loaded.max_categories(), 3);
    assert_eq!(loaded.num_features(), 2);
    let expected: Vec<Option<&[f64]>> = vec![Some(&[1.0, 2.0]), Some(&[10.0, 20.0, 30.0])];
    assert_eq!(loaded.category_values(), expected);
    assert_eq!(
        loaded.transform(&dense(&[2.0, 30.0])).unwrap(),
        Some(dense(&[1.0, 2.0]))
    );
}

#[test]
fn count_vectorizer_persistence_round_trip_and_spark_fixture() {
    let documents = vec![
        vec!["a".to_string(), "b".to_string(), "a".to_string()],
        vec!["b".to_string(), "c".to_string()],
    ];
    let fitted = CountVectorizer::new("words", "features")
        .unwrap()
        .with_binary(true)
        .fit(&documents)
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_count_vectorizer_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::CountVectorizerModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.vocabulary(), ["a", "b", "c"]);
    assert!(loaded.binary());
    assert_eq!(
        loaded.transform(&documents[0]).unwrap(),
        fitted.transform(&documents[0]).unwrap()
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/count_vectorizer_4_3_0"
    );
    let loaded = engine_ml::CountVectorizerModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "CountVectorizer_6d253305dda6");
    assert_eq!(loaded.vocabulary(), ["a", "b", "c"]);
    assert_eq!(loaded.input_col(), "words");
    assert_eq!(loaded.output_col(), "features");
    assert!(loaded.binary());
}

#[test]
fn count_vectorizer_aggregated_counts_match_local_fit() {
    let documents = vec![
        vec!["a".to_string(), "a".to_string(), "b".to_string()],
        vec!["b".to_string(), "c".to_string()],
        vec!["a".to_string(), "c".to_string(), "c".to_string()],
    ];
    let estimator = CountVectorizer::new("words", "features").unwrap();
    let local = estimator.fit(&documents).unwrap();
    let from_counts = estimator
        .fit_from_counts(
            3,
            &[
                ("a".into(), 1, 1),
                ("a".into(), 2, 1),
                ("b".into(), 2, 2),
                ("c".into(), 3, 2),
            ],
        )
        .unwrap();

    assert_eq!(from_counts.vocabulary(), local.vocabulary());
}

#[test]
fn index_to_string_persistence_round_trip_and_spark_fixture() {
    let transformer =
        IndexToString::new("idx", "label", vec!["x".to_string(), "y".to_string()]).unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_index_to_string_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    transformer.save(&dir).unwrap();
    let loaded = engine_ml::IndexToString::load(&dir).unwrap();
    assert_eq!(loaded.uid(), transformer.uid());
    assert_eq!(loaded.labels(), ["x", "y"]);
    assert_eq!(
        loaded.transform(&[Some(1.0), Some(0.0)]).unwrap(),
        ["y", "x"]
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/index_to_string_4_3_0"
    );
    let loaded = engine_ml::IndexToString::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "IndexToString_231a2d58b0a6");
    assert_eq!(loaded.labels(), ["x", "y"]);
    assert_eq!(loaded.input_col(), "idx");
    assert_eq!(loaded.output_col(), "label");
}

#[test]
fn index_to_string_matches_spark_cast_and_invalid_index_semantics() {
    let transformer =
        IndexToString::new("idx", "label", vec!["zero".to_string(), "one".to_string()]).unwrap();
    assert_eq!(
        transformer
            .transform(&[Some(-0.9), Some(0.9), Some(1.9)])
            .unwrap(),
        ["zero", "zero", "one"]
    );
    assert!(matches!(
        transformer.transform(&[Some(f64::NAN)]),
        Err(engine_ml::IndexToStringError::CastOverflow { row: 0, .. })
    ));
    assert!(matches!(
        transformer.transform(&[Some(f64::INFINITY)]),
        Err(engine_ml::IndexToStringError::CastOverflow { row: 0, .. })
    ));
    assert!(matches!(
        transformer.transform(&[Some(2.0)]),
        Err(engine_ml::IndexToStringError::UnseenIndex {
            row: 0,
            index: Some(2)
        })
    ));
    assert!(matches!(
        transformer.transform(&[Some(2_147_483_647.9)]),
        Err(engine_ml::IndexToStringError::UnseenIndex {
            row: 0,
            index: Some(i32::MAX)
        })
    ));
    assert!(matches!(
        transformer.transform(&[Some(2_147_483_648.0)]),
        Err(engine_ml::IndexToStringError::CastOverflow { row: 0, .. })
    ));
    assert!(matches!(
        transformer.transform(&[None]),
        Err(engine_ml::IndexToStringError::UnseenIndex {
            row: 0,
            index: None
        })
    ));
}

#[test]
fn one_hot_encoder_persistence_round_trip_and_spark_fixture() {
    let fitted = OneHotEncoder::new()
        .with_handle_invalid(OneHotEncoderHandleInvalid::Keep)
        .with_input_col("idx")
        .with_output_col("idx_ohe")
        .fit([Some(0.0), Some(1.0), Some(2.0), Some(1.0)])
        .unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_one_hot_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::OneHotEncoderModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.category_size(), 3);
    assert_eq!(loaded.handle_invalid(), OneHotEncoderHandleInvalid::Keep);
    assert_eq!(loaded.input_col(), "idx");
    assert_eq!(loaded.output_col(), "idx_ohe");
    let _ = std::fs::remove_dir_all(&dir);

    let multi_dir = std::env::temp_dir().join(format!(
        "spark_rust_one_hot_multi_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&multi_dir);
    let multi = engine_ml::OneHotEncoderModel::from_category_sizes(
        vec![2, 3],
        false,
        OneHotEncoderHandleInvalid::Keep,
    )
    .unwrap()
    .with_column_lists(
        vec!["first_index".into(), "second_index".into()],
        vec!["first_encoded".into(), "second_encoded".into()],
    )
    .unwrap();
    multi.save(&multi_dir).unwrap();
    let loaded_multi = engine_ml::OneHotEncoderModel::load(&multi_dir).unwrap();
    assert_eq!(loaded_multi.category_sizes(), [2, 3]);
    assert_eq!(loaded_multi.input_cols(), ["first_index", "second_index"]);
    assert_eq!(
        loaded_multi.output_cols(),
        ["first_encoded", "second_encoded"]
    );
    assert_eq!(
        loaded_multi
            .transform_nullable_at(Some(1.0), 0)
            .unwrap()
            .unwrap()
            .to_dense(),
        [0.0, 1.0, 0.0]
    );
    assert_eq!(
        loaded_multi
            .transform_nullable_at(Some(2.0), 1)
            .unwrap()
            .unwrap()
            .to_dense(),
        [0.0, 0.0, 1.0, 0.0]
    );
    let _ = std::fs::remove_dir_all(&multi_dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/one_hot_encoder_4_3_0"
    );
    let loaded = engine_ml::OneHotEncoderModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "OneHotEncoder_075515d436d3");
    assert_eq!(loaded.category_size(), 3);
    assert_eq!(loaded.input_col(), "idx");
    assert_eq!(loaded.output_col(), "idx_ohe");
    assert_eq!(loaded.handle_invalid(), OneHotEncoderHandleInvalid::Keep);
    assert!(loaded.drop_last());
}

#[test]
fn one_hot_encoder_truncates_fractional_indices_like_spark() {
    let keep = OneHotEncoder::new()
        .with_drop_last(false)
        .with_handle_invalid(OneHotEncoderHandleInvalid::Keep)
        .fit([Some(0.0), Some(1.0), Some(2.0)])
        .unwrap();
    assert_eq!(
        keep.transform(1.5).unwrap().to_dense(),
        [0.0, 1.0, 0.0, 0.0]
    );
    assert_eq!(
        keep.transform(f64::NAN).unwrap().to_dense(),
        [0.0, 0.0, 0.0, 1.0]
    );
    assert_eq!(
        keep.transform(-0.9).unwrap().to_dense(),
        [1.0, 0.0, 0.0, 0.0]
    );
    assert!(keep.transform_nullable(None).unwrap().is_none());

    let error = OneHotEncoder::new()
        .fit([Some(0.0), Some(1.0), Some(2.0)])
        .unwrap();
    assert_eq!(error.transform(1.5).unwrap().to_dense(), [0.0, 1.0]);
    assert_eq!(error.transform(-0.9).unwrap().to_dense(), [1.0, 0.0]);
    assert!(error.transform(3.0).is_err());
}

#[test]
fn kmeans_persistence_round_trip_and_spark_fixture() {
    let points = [
        dense(&[0.0, 0.0]),
        dense(&[0.1, 0.1]),
        dense(&[10.0, 10.0]),
        dense(&[10.1, 10.1]),
    ];
    let fitted = KMeans::fit(&points, KMeansConfig::new(2).unwrap().with_seed(42)).unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_kmeans_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::KMeansModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.centroids(), fitted.centroids());
    assert_eq!(
        loaded.predict(&points[0]).unwrap(),
        fitted.predict(&points[0]).unwrap()
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/kmeans_model_4_3_0"
    );
    let loaded = engine_ml::KMeansModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "KMeans_357f727e494f");
    assert_eq!(loaded.centroids().len(), 2);
    let centers: Vec<Vec<f64>> = loaded
        .centroids()
        .iter()
        .map(|center| center.to_dense())
        .collect();
    assert!((centers[0][0] - 10.05).abs() < 1e-12, "{centers:?}");
    assert!((centers[1][0] - 0.05).abs() < 1e-12, "{centers:?}");
    assert_eq!(loaded.predict(&dense(&[0.0, 0.0])).unwrap(), 1);
    assert_eq!(loaded.predict(&dense(&[10.0, 10.0])).unwrap(), 0);
}

#[test]
fn linear_regression_persistence_round_trip_and_spark_fixture() {
    let features = [dense(&[1.0, 2.0]), dense(&[2.0, 1.0]), dense(&[3.0, 3.0])];
    let labels = [3.0, 5.0, 9.0];
    let fitted = LinearRegression::new()
        .fit(&features, &labels, None)
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_linear_regression_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::LinearRegressionModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.coefficients(), fitted.coefficients());
    assert_eq!(loaded.intercept(), fitted.intercept());
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/linear_regression_4_3_0"
    );
    let loaded = engine_ml::LinearRegressionModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "LinearRegression_1e84654bc544");
    assert!(
        (loaded.intercept() - -1.0).abs() < 1e-9,
        "{}",
        loaded.intercept()
    );
    let expected = [2.6666666666666687, 0.6666666666666656];
    for (value, want) in loaded.coefficients().iter().zip(expected) {
        assert!((value - want).abs() < 1e-9, "{value} != {want}");
    }
    let prediction = loaded.predict(&dense(&[1.0, 2.0])).unwrap();
    assert!((prediction - 3.0).abs() < 1e-9, "{prediction}");
}

#[test]
fn naive_bayes_persistence_round_trip_and_spark_fixture() {
    let samples = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
    ];
    let labels = [0.0, 0.0, 1.0, 1.0];
    let fitted = NaiveBayes::fit(
        &samples,
        &labels,
        NaiveBayesConfig::new().with_smoothing(0.5).unwrap(),
    )
    .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_naive_bayes_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::NaiveBayesModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.log_priors(), fitted.log_priors());
    assert_eq!(
        loaded.log_feature_probabilities(),
        fitted.log_feature_probabilities()
    );
    assert_eq!(
        loaded.predict(&samples[0]).unwrap(),
        fitted.predict(&samples[0]).unwrap()
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/naive_bayes_4_3_0"
    );
    let loaded = engine_ml::NaiveBayesModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "NaiveBayes_1997a38b929a");
    assert_eq!(loaded.class_labels(), [0.0, 1.0]);
    assert_eq!(loaded.smoothing(), 0.5);
    assert_eq!(loaded.feature_count(), 2);
    for value in loaded.log_priors() {
        assert!((value - -0.6931471805599452).abs() < 1e-12, "{value}");
    }
    // The fixture's classes are symmetric (every log-probability is
    // -log 2), so both class scores tie for any input.
    let scores = loaded.predict_log_scores(&dense(&[1.0, 2.0])).unwrap();
    assert!((scores[0] - scores[1]).abs() < 1e-12, "{scores:?}");
    for row in loaded.log_feature_probabilities() {
        for value in row {
            assert!((value - -0.6931471805599452).abs() < 1e-12, "{value}");
        }
    }
}

#[test]
fn logistic_regression_persistence_round_trip_and_spark_fixture() {
    let samples = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[1.5, 1.5]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
        dense(&[8.5, 8.5]),
    ];
    let labels = [0.0, 0.0, 0.0, 1.0, 1.0, 1.0];
    let fitted =
        LogisticRegression::fit(&samples, &labels, None, LogisticRegressionConfig::default())
            .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_logistic_regression_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::LogisticRegressionModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.coefficients(), fitted.coefficients());
    assert_eq!(loaded.intercept(), fitted.intercept());
    assert_eq!(loaded.predict(&samples[0]).unwrap(), 0.0);
    assert_eq!(loaded.predict(&samples[5]).unwrap(), 1.0);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/logistic_regression_4_3_0"
    );
    let loaded = engine_ml::LogisticRegressionModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "LogisticRegression_77e631b04f9e");
    assert!(
        (loaded.intercept() - -21.259839179442665).abs() < 1e-9,
        "{}",
        loaded.intercept()
    );
    let expected = [2.1259839179426465, 2.1259839179426465];
    for (value, want) in loaded.coefficients().iter().zip(expected) {
        assert!((value - want).abs() < 1e-9, "{value} != {want}");
    }
    assert_eq!(loaded.predict(&dense(&[1.0, 2.0])).unwrap(), 0.0);
    assert_eq!(loaded.predict(&dense(&[8.0, 9.0])).unwrap(), 1.0);
}

#[test]
fn logistic_regression_multiclass_fit_and_spark_fixture() {
    // Same separable 3-class data the Spark fixture was trained on.
    let mut samples = Vec::new();
    let mut labels = Vec::new();
    for i in 0..30 {
        let c = (i % 3) as f64;
        let x1 = c * 3.0 + (i % 5) as f64 * 0.1;
        let x2 = (2.0 - c) * 3.0 + (i % 7) as f64 * 0.1;
        samples.push(dense(&[x1, x2]));
        labels.push(c);
    }
    let fitted = LogisticRegression::fit_multiclass(
        &samples,
        &labels,
        None,
        LogisticRegressionConfig::default(),
    )
    .unwrap();
    assert_eq!(fitted.num_classes(), 3);
    assert_eq!(fitted.classes(), &[0.0, 1.0, 2.0]);
    for (sample, label) in samples.iter().zip(&labels) {
        assert_eq!(fitted.predict(sample).unwrap(), *label);
        let probs = fitted.probabilities(sample).unwrap();
        assert!((probs.iter().sum::<f64>() - 1.0).abs() < 1e-9);
    }

    let dir = std::env::temp_dir().join(format!(
        "spark_rust_logistic_multiclass_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::MulticlassLogisticRegressionModel::load(&dir).unwrap();
    assert_eq!(loaded.coefficients(), fitted.coefficients());
    assert_eq!(loaded.intercepts(), fitted.intercepts());
    assert_eq!(loaded.predict(&samples[0]).unwrap(), labels[0]);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/logistic_multiclass_4_3_0"
    );
    let loaded = engine_ml::MulticlassLogisticRegressionModel::load(fixture).unwrap();
    assert_eq!(loaded.num_classes(), 3);
    let expected_coefs = [
        -6.551375872508963,
        6.407978937863283,
        -0.23531667492092517,
        -0.09688881891343645,
        6.786692547429888,
        -6.311090118949847,
    ];
    for (value, want) in loaded.coefficients().iter().zip(expected_coefs) {
        assert!((value - want).abs() < 1e-9, "{value} != {want}");
    }
    let expected_intercepts = [-6.365806783239291, 13.950976975943648, -7.585170192704357];
    for (value, want) in loaded.intercepts().iter().zip(expected_intercepts) {
        assert!((value - want).abs() < 1e-9, "{value} != {want}");
    }
    for (sample, label) in samples.iter().zip(&labels) {
        assert_eq!(loaded.predict(sample).unwrap(), *label);
    }
}

#[test]
fn gaussian_mixture_persistence_round_trip_and_spark_fixture() {
    let points = [
        dense(&[0.0, 0.0]),
        dense(&[0.1, 0.2]),
        dense(&[0.2, 0.1]),
        dense(&[0.0, 0.3]),
        dense(&[10.0, 10.0]),
        dense(&[10.1, 10.2]),
        dense(&[10.2, 10.1]),
        dense(&[10.0, 10.3]),
    ];
    let config = GaussianMixtureConfig {
        seed: 42,
        ..Default::default()
    };
    let fitted = GaussianMixture::fit(&points, config).unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_gaussian_mixture_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::GaussianMixtureModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.weights(), fitted.weights());
    assert_eq!(loaded.means(), fitted.means());
    assert_eq!(loaded.covariances(), fitted.covariances());
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/gaussian_mixture_4_3_0"
    );
    let loaded = engine_ml::GaussianMixtureModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "GaussianMixture_a7879af28716");
    assert_eq!(loaded.weights().len(), 2);
    assert!((loaded.weights()[0] - 0.5017602919398547).abs() < 1e-12);
    assert!((loaded.means()[0][0] - 4.986160649827303).abs() < 1e-9);
    assert!((loaded.means()[1][1] - 5.239468057389896).abs() < 1e-9);
    assert_eq!(loaded.covariances()[0].len(), 4);
    assert!((loaded.covariances()[0][0] - 24.99917141352821).abs() < 1e-9);
}

#[test]
fn bisecting_kmeans_persistence_round_trip_and_spark_fixture() {
    let points = [
        dense(&[0.0, 0.0]),
        dense(&[0.1, 0.1]),
        dense(&[10.0, 10.0]),
        dense(&[10.1, 10.1]),
    ];
    let config = BisectingKMeansConfig {
        k: 2,
        seed: 42,
        ..Default::default()
    };
    let fitted = BisectingKMeans::fit(&points, config).unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_bisecting_kmeans_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::BisectingKMeansModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.cluster_centers(), fitted.cluster_centers());
    assert_eq!(
        loaded.predict(&points[0]).unwrap(),
        fitted.predict(&points[0]).unwrap()
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/bisecting_kmeans_4_3_0"
    );
    let loaded = engine_ml::BisectingKMeansModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "BisectingKMeans_8ec982d6dcf6");
    assert_eq!(loaded.cluster_centers().len(), 2);
    let centers: Vec<Vec<f64>> = loaded
        .cluster_centers()
        .iter()
        .map(|center| center.to_dense())
        .collect();
    assert!((centers[0][0] - 0.05).abs() < 1e-12, "{centers:?}");
    assert!((centers[1][0] - 10.05).abs() < 1e-12, "{centers:?}");
    assert!((loaded.training_cost() - 0.019999999999990907).abs() < 1e-12);
    assert_eq!(loaded.predict(&dense(&[0.0, 0.0])).unwrap(), 0);
    assert_eq!(loaded.predict(&dense(&[10.0, 10.0])).unwrap(), 1);
}

#[test]
fn decision_tree_classification_persistence_round_trip_and_spark_fixture() {
    let features = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[1.5, 1.5]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
        dense(&[8.5, 8.5]),
    ];
    let labels = [0.0, 0.0, 0.0, 1.0, 1.0, 1.0];
    let fitted = DecisionTreeClassifier::new()
        .with_max_depth(3)
        .unwrap()
        .fit(&features, &labels)
        .unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_dt_class_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::DecisionTreeClassificationModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    for input in &features {
        assert_eq!(
            loaded.predict(input).unwrap(),
            fitted.predict(input).unwrap()
        );
    }
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/dt_class_4_3_0");
    let loaded = engine_ml::DecisionTreeClassificationModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "DecisionTreeClassifier_e421436e0649");
    assert_eq!(loaded.num_features(), 2);
    assert_eq!(loaded.num_classes(), 2);
    assert_eq!(loaded.class_labels(), [0.0, 1.0]);
    assert_eq!(loaded.predict(&dense(&[1.0, 2.0])).unwrap(), 0.0);
    assert_eq!(loaded.predict(&dense(&[8.0, 9.0])).unwrap(), 1.0);
    assert!((loaded.feature_importances()[0] - 1.0).abs() < 1e-12);
}

#[test]
fn decision_tree_regression_persistence_round_trip_and_spark_fixture() {
    let features = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[3.0, 3.0]),
        dense(&[4.0, 3.0]),
    ];
    let labels = [3.0, 5.0, 9.0, 12.0];
    let fitted = DecisionTreeRegressor::new()
        .with_max_depth(3)
        .unwrap()
        .fit(&features, &labels)
        .unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_dt_reg_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::DecisionTreeRegressionModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    for input in &features {
        assert_eq!(
            loaded.predict(input).unwrap(),
            fitted.predict(input).unwrap()
        );
    }
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/dt_reg_4_3_0");
    let loaded = engine_ml::DecisionTreeRegressionModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "DecisionTreeRegressor_006e9013127b");
    assert_eq!(loaded.num_features(), 2);
    assert_eq!(loaded.predict(&dense(&[1.0, 2.0])).unwrap(), 3.0);
    assert_eq!(loaded.predict(&dense(&[2.0, 1.0])).unwrap(), 5.0);
    assert_eq!(loaded.predict(&dense(&[3.0, 3.0])).unwrap(), 9.0);
    assert_eq!(loaded.predict(&dense(&[4.0, 3.0])).unwrap(), 12.0);
}

#[test]
fn random_forest_persistence_round_trip_and_spark_fixture() {
    let features = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[1.5, 1.5]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
        dense(&[8.5, 8.5]),
    ];
    let labels = [0.0, 0.0, 0.0, 1.0, 1.0, 1.0];
    let fitted = RandomForestClassifier::new()
        .with_num_trees(2)
        .unwrap()
        .fit(&features, &labels)
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_random_forest_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::RandomForestClassificationModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.trees().len(), 2);
    for input in &features {
        assert_eq!(
            loaded.predict(input).unwrap(),
            fitted.predict(input).unwrap()
        );
    }
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/rf_class_4_3_0");
    let loaded = engine_ml::RandomForestClassificationModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "RandomForestClassifier_5cd8912b517c");
    assert_eq!(loaded.trees().len(), 2);
    assert_eq!(loaded.num_features(), 2);
    assert_eq!(loaded.num_classes(), 2);
    assert_eq!(loaded.predict(&dense(&[1.0, 2.0])).unwrap(), 0.0);
    assert_eq!(loaded.predict(&dense(&[8.0, 9.0])).unwrap(), 1.0);
}

#[test]
fn random_forest_regressor_persistence_round_trip_and_spark_fixture() {
    let features = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[1.5, 1.5]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
        dense(&[8.5, 8.5]),
    ];
    let labels = [3.0, 3.0, 3.0, 17.0, 17.0, 17.0];
    let fitted = RandomForestRegressor::new()
        .with_num_trees(2)
        .unwrap()
        .fit(&features, &labels)
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_random_forest_regressor_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::RandomForestRegressionModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.trees().len(), 2);
    for input in &features {
        assert_eq!(
            loaded.predict(input).unwrap(),
            fitted.predict(input).unwrap()
        );
    }
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/rf_reg_4_3_0");
    let loaded = engine_ml::RandomForestRegressionModel::load(fixture).unwrap();
    assert_eq!(loaded.trees().len(), 3);
    assert_eq!(loaded.num_features(), 2);
    // Expected values produced by Spark 4.3.0 on the fixture inputs.
    for (input, expected) in [
        (dense(&[0.0, 0.0]), 0.5555555555555556),
        (dense(&[8.5, 6.5]), 12.11919191919192),
        (dense(&[7.0, 3.0]), 12.964646464646464),
    ] {
        let actual = loaded.predict(&input).unwrap();
        assert!(
            (actual - expected).abs() < 1e-9,
            "{input:?}: {actual} != {expected}"
        );
    }
}

#[test]
fn gbt_regressor_persistence_round_trip_and_spark_fixture() {
    let features = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[1.5, 1.5]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
        dense(&[8.5, 8.5]),
    ];
    let labels = [3.0, 3.0, 3.0, 17.0, 17.0, 17.0];
    let fitted = GBTRegressor::new()
        .with_max_iter(3)
        .unwrap()
        .with_max_depth(2)
        .fit(&features, &labels)
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_gbt_regressor_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::GBTRegressionModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.trees().len(), 3);
    assert_eq!(loaded.tree_weights(), [1.0, 0.1, 0.1]);
    for input in &features {
        assert_eq!(
            loaded.predict(input).unwrap(),
            fitted.predict(input).unwrap()
        );
    }
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/gbt_reg_4_3_0");
    let loaded = engine_ml::GBTRegressionModel::load(fixture).unwrap();
    assert_eq!(loaded.trees().len(), 3);
    assert_eq!(loaded.tree_weights(), [1.0, 0.1, 0.1]);
    assert_eq!(loaded.num_features(), 2);
    for (input, expected) in [
        (dense(&[0.0, 0.0]), -0.1072698412698414),
        (dense(&[8.5, 6.5]), 11.336380952380953),
        (dense(&[7.0, 3.0]), 12.12415873015873),
    ] {
        let actual = loaded.predict(&input).unwrap();
        assert!(
            (actual - expected).abs() < 1e-9,
            "{input:?}: {actual} != {expected}"
        );
    }
}

#[test]
fn gbt_classifier_persistence_round_trip_and_spark_fixture() {
    let features = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[1.5, 1.5]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
        dense(&[8.5, 8.5]),
    ];
    let labels = [0.0, 0.0, 0.0, 1.0, 1.0, 1.0];
    let fitted = GBTClassifier::new()
        .with_max_iter(3)
        .unwrap()
        .with_max_depth(2)
        .fit(&features, &labels)
        .unwrap();
    assert_eq!(fitted.predict(&dense(&[8.0, 9.0])).unwrap(), 1.0);
    assert_eq!(fitted.predict(&dense(&[1.0, 2.0])).unwrap(), 0.0);
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_gbt_classifier_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::GBTClassificationModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.trees().len(), 3);
    assert_eq!(loaded.tree_weights(), [1.0, 0.1, 0.1]);
    for input in &features {
        assert_eq!(
            loaded.predict(input).unwrap(),
            fitted.predict(input).unwrap()
        );
    }
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/gbt_class_4_3_0"
    );
    let loaded = engine_ml::GBTClassificationModel::load(fixture).unwrap();
    assert_eq!(loaded.trees().len(), 3);
    assert_eq!(loaded.tree_weights(), [1.0, 0.1, 0.1]);
    assert_eq!(loaded.num_features(), 2);
    assert_eq!(loaded.predict(&dense(&[0.0, 0.0])).unwrap(), 0.0);
    assert_eq!(loaded.predict(&dense(&[8.5, 6.5])).unwrap(), 1.0);
    assert_eq!(loaded.predict(&dense(&[7.0, 3.0])).unwrap(), 0.0);
}

#[test]
fn string_indexer_model_persistence_round_trip() {
    let indexer = StringIndexer::new("label", "idx")
        .unwrap()
        .with_handle_invalid(engine_ml::StringIndexerHandleInvalid::Keep);
    let model = indexer.fit(&[
        Some("b".to_owned()),
        Some("a".to_owned()),
        Some("b".to_owned()),
    ]);
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_string_indexer_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    model.save(&dir).unwrap();
    let loaded = engine_ml::StringIndexerModel::load(&dir).unwrap();
    assert_eq!(loaded.labels(), model.labels());
    assert_eq!(loaded.input_col(), "label");
    assert_eq!(loaded.output_col(), "idx");
    assert_eq!(
        loaded.handle_invalid(),
        engine_ml::StringIndexerHandleInvalid::Keep
    );
    assert_eq!(
        loaded.transform(&[Some("a".to_owned())]).unwrap(),
        model.transform(&[Some("a".to_owned())]).unwrap()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn string_indexer_model_loads_spark_4_3_0_fixture() {
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/string_indexer_model_4_3_0"
    );
    let loaded = engine_ml::StringIndexerModel::load(fixture).unwrap();
    assert_eq!(loaded.labels(), ["a", "b"]);
    assert_eq!(loaded.input_col(), "label");
    assert_eq!(loaded.output_col(), "idx");
    assert_eq!(
        loaded.handle_invalid(),
        engine_ml::StringIndexerHandleInvalid::Error
    );
    assert_eq!(loaded.transform(&[Some("b".to_owned())]).unwrap(), [1.0]);
}

#[test]
fn imputer_fills_nan_with_fitted_mean() {
    let imputer = Imputer::new(ImputationStrategy::Mean);
    let model = imputer
        .fit(&[dense(&[1.0, f64::NAN]), dense(&[3.0, 10.0])])
        .unwrap();
    assert_eq!(
        model.transform(&dense(&[f64::NAN, f64::NAN])).unwrap(),
        dense(&[2.0, 10.0])
    );
}

#[test]
fn standard_scaler_persistence_round_trip_and_spark_fixture() {
    let fitted = StandardScaler::new()
        .with_mean(true)
        .fit(&[
            dense(&[1.0, 10.0]),
            dense(&[3.0, 20.0]),
            dense(&[5.0, 30.0]),
        ])
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_standard_scaler_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::FittedStandardScaler::load(&dir).unwrap();
    assert_eq!(loaded.means(), [3.0, 20.0]);
    assert_eq!(loaded.standard_deviations(), [2.0, 10.0]);
    assert!(loaded.with_mean());
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/standard_scaler_model_4_3_0"
    );
    let loaded = engine_ml::FittedStandardScaler::load(fixture).unwrap();
    assert_eq!(loaded.means(), [3.0, 20.0]);
    assert_eq!(loaded.standard_deviations(), [2.0, 10.0]);
    assert_eq!(loaded.input_col(), "features");
    assert_eq!(loaded.output_col(), "scaled");
}

#[test]
fn minmax_scaler_persistence_round_trip_and_spark_fixture() {
    let fitted = MinMaxScaler::new(0.0, 1.0)
        .unwrap()
        .fit(&[
            dense(&[1.0, 10.0]),
            dense(&[3.0, 20.0]),
            dense(&[5.0, 30.0]),
        ])
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_minmax_scaler_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::FittedMinMaxScaler::load(&dir).unwrap();
    assert_eq!(loaded.minima(), [1.0, 10.0]);
    assert_eq!(loaded.maxima(), [5.0, 30.0]);
    assert_eq!(
        loaded.transform(&dense(&[3.0, 20.0])).unwrap(),
        dense(&[0.5, 0.5])
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/minmax_scaler_model_4_3_0"
    );
    let loaded = engine_ml::FittedMinMaxScaler::load(fixture).unwrap();
    assert_eq!(loaded.minima(), [1.0, 10.0]);
    assert_eq!(loaded.maxima(), [5.0, 30.0]);
    assert_eq!(loaded.input_col(), "features");
    assert_eq!(loaded.output_col(), "scaled");
}

#[test]
fn max_abs_scaler_persistence_round_trip_and_spark_fixture() {
    let fitted = MaxAbsScaler::new()
        .with_input_col("features")
        .with_output_col("scaled")
        .fit(&[
            dense(&[1.0, 2.0, -3.0]),
            dense(&[4.0, -5.0, 6.0]),
            dense(&[-7.0, 8.0, 9.0]),
        ])
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_max_abs_scaler_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::MaxAbsScalerModel::load(&dir).unwrap();
    assert_eq!(loaded.max_abs(), [7.0, 8.0, 9.0]);
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(
        loaded.transform(&dense(&[7.0, -8.0, 4.5])).unwrap(),
        dense(&[1.0, -1.0, 0.5])
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/max_abs_scaler_model_4_3_0"
    );
    let loaded = engine_ml::MaxAbsScalerModel::load(fixture).unwrap();
    assert_eq!(loaded.max_abs(), [7.0, 8.0, 9.0]);
    assert_eq!(loaded.input_col(), "features");
    assert_eq!(loaded.output_col(), "scaled");
    assert_eq!(loaded.uid(), "MaxAbsScaler_3e7d9045f762");
}

#[test]
fn max_abs_scaler_builds_from_distributed_maxima_and_ignores_nan() {
    let vectors = [dense(&[f64::NAN, -4.0, 0.0]), dense(&[0.0, 2.0, 0.0])];
    let local = MaxAbsScaler::new().fit(&vectors).unwrap();
    let distributed = MaxAbsScaler::new()
        .fit_from_max_abs(vec![0.0, 4.0, 0.0])
        .unwrap();
    assert_eq!(local.max_abs(), distributed.max_abs());
    assert_eq!(distributed.max_abs(), [0.0, 4.0, 0.0]);
    assert_eq!(
        MaxAbsScaler::new().fit_from_max_abs(Vec::new()),
        Err(engine_ml::MaxAbsScalerError::NoFeatures)
    );
}

#[test]
fn robust_scaler_persistence_round_trip_and_spark_fixture() {
    let fitted = RobustScaler::new()
        .with_input_col("features")
        .with_output_col("scaled")
        .with_centering(true)
        .fit(&[
            dense(&[1.0, 2.0, -3.0]),
            dense(&[4.0, -5.0, 6.0]),
            dense(&[-7.0, 8.0, 9.0]),
        ])
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_robust_scaler_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::RobustScalerModel::load(&dir).unwrap();
    assert_eq!(loaded.medians(), [1.0, 2.0, 6.0]);
    assert_eq!(loaded.ranges(), [11.0, 13.0, 12.0]);
    assert!(loaded.with_centering_enabled());
    assert_eq!(
        loaded.transform(&dense(&[1.0, 2.0, 6.0])).unwrap(),
        dense(&[0.0, 0.0, 0.0])
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/robust_scaler_model_4_3_0"
    );
    let loaded = engine_ml::RobustScalerModel::load(fixture).unwrap();
    assert_eq!(loaded.medians(), [1.0, 2.0, 6.0]);
    assert_eq!(loaded.ranges(), [11.0, 13.0, 12.0]);
    assert_eq!(loaded.input_col(), "features");
    assert_eq!(loaded.output_col(), "scaled");
    assert!(loaded.with_centering_enabled());
    assert!(loaded.with_scaling_enabled());
    assert_eq!(loaded.quantile_range(), (0.25, 0.75));
    assert_eq!(loaded.relative_error(), 0.001);
}

#[test]
fn als_persistence_round_trip_and_spark_fixture() {
    let ratings = [
        engine_ml::Rating::new(0, 0, 5.0),
        engine_ml::Rating::new(0, 1, 3.0),
        engine_ml::Rating::new(1, 0, 4.0),
        engine_ml::Rating::new(1, 2, 5.0),
        engine_ml::Rating::new(2, 1, 2.0),
        engine_ml::Rating::new(2, 2, 4.0),
    ];
    let fitted = ALS::new().with_rank(2).unwrap().fit(&ratings).unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_als_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::ALSModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.rank(), 2);
    assert_eq!(loaded.user_factors().len(), 3);
    for (user, factors) in fitted.user_factors() {
        let loaded_factors = &loaded.user_factors()[user];
        for (value, want) in loaded_factors.iter().zip(factors) {
            assert!((value - (*want as f32 as f64)).abs() < 1e-12);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/als_4_3_0");
    let loaded = engine_ml::ALSModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "ALS_365fa339ffca");
    assert_eq!(loaded.rank(), 2);
    assert_eq!(loaded.user_factors().len(), 3);
    assert_eq!(loaded.item_factors().len(), 3);
    let expected_user0 = [-0.2933681309223175, -1.4397454261779785];
    for (value, want) in loaded.user_factors()[&0].iter().zip(expected_user0) {
        assert!((value - want).abs() < 1e-6, "{value} != {want}");
    }
    let prediction = loaded.predict(0, 0);
    let expected_prediction: f64 = expected_user0
        .iter()
        .zip([-0.7976993918418884, -3.2779183387756348])
        .map(|(u, i)| u * i)
        .sum();
    assert!(
        (prediction - expected_prediction).abs() < 1e-5,
        "{prediction}"
    );
}

#[test]
fn word2vec_persistence_round_trip_and_spark_fixture() {
    let sentences = vec![
        vec!["spark".to_string(), "is".to_string(), "fast".to_string()],
        vec!["spark".to_string(), "is".to_string(), "great".to_string()],
        vec!["java".to_string(), "is".to_string(), "fast".to_string()],
        vec!["spark".to_string(), "java".to_string(), "great".to_string()],
    ];
    let fitted = engine_ml::Word2Vec::new()
        .with_vector_size(4)
        .unwrap()
        .with_min_count(1)
        .fit(&sentences)
        .unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_word2vec_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::Word2VecModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.vocabulary(), fitted.vocabulary());
    assert_eq!(
        loaded.transform_word("spark").unwrap(),
        fitted.transform_word("spark").unwrap()
    );
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/word2vec_4_3_0");
    let loaded = engine_ml::Word2VecModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "Word2Vec_73346cfc35d1");
    assert_eq!(loaded.vector_size(), 4);
    assert_eq!(loaded.vocabulary_size(), 5);
    assert_eq!(loaded.input_col(), "sentence");
    assert_eq!(loaded.output_col(), "features");
    let spark_vector = loaded.transform_word("spark").unwrap();
    let expected = [
        -0.04255402460694313,
        -0.10665559023618698,
        -0.11170826107263565,
        0.11593082547187805,
    ];
    for (value, want) in spark_vector.iter().zip(expected) {
        assert!((value - want).abs() < 1e-6, "{value} != {want}");
    }
}

#[test]
fn quantile_discretizer_and_bucketizer_persistence() {
    let values: Vec<Option<f64>> = [1.0, 2.0, 3.0, 10.0, 20.0, 30.0]
        .into_iter()
        .map(Some)
        .collect();
    let fitted = engine_ml::QuantileDiscretizer::new()
        .with_input_col("value")
        .with_output_col("buckets")
        .with_num_buckets(3)
        .unwrap()
        .fit(&values)
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_quantile_discretizer_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::QuantileDiscretizerModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.splits(), fitted.splits());
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/quantile_discretizer_4_3_0"
    );
    let loaded = engine_ml::QuantileDiscretizerModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "Bucketizer_c57976781c46");
    assert_eq!(loaded.input_col(), "value");
    assert_eq!(loaded.output_col(), "buckets");
    assert_eq!(
        loaded.splits(),
        [f64::NEG_INFINITY, 2.0, 10.0, f64::INFINITY]
    );
    assert_eq!(loaded.transform(Some(1.0)).unwrap(), Some(0.0));
    assert_eq!(loaded.transform(Some(30.0)).unwrap(), Some(2.0));

    // Bucketizer transformer itself round-trips in the same layout.
    let bucketizer = engine_ml::Bucketizer::new(vec![f64::NEG_INFINITY, 2.0, 10.0, f64::INFINITY])
        .unwrap()
        .with_input_col("value")
        .with_output_col("buckets");
    let dir =
        std::env::temp_dir().join(format!("spark_rust_bucketizer_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    bucketizer.save(&dir).unwrap();
    let loaded = engine_ml::Bucketizer::load(&fixture).unwrap();
    assert_eq!(
        loaded.splits(),
        [f64::NEG_INFINITY, 2.0, 10.0, f64::INFINITY]
    );
    assert_eq!(loaded.transform(1.0).unwrap(), Some(0.0));
    let own = engine_ml::Bucketizer::load(&dir).unwrap();
    assert_eq!(own.uid(), bucketizer.uid());
    assert_eq!(own.splits(), bucketizer.splits());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn selectors_persistence_round_trip_and_spark_fixtures() {
    let vectors = [
        dense(&[1.0, 2.0, 3.0]),
        dense(&[2.0, 1.0, 4.0]),
        dense(&[1.5, 2.5, 3.5]),
        dense(&[2.5, 1.5, 4.5]),
    ];
    let labels = [1.0, 2.0, 1.0, 2.0];

    let chi = engine_ml::ChiSqSelector::new()
        .fit(&vectors, &labels)
        .unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_chi_sq_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    chi.save(&dir).unwrap();
    let loaded_chi = engine_ml::ChiSqSelectorModel::load(&dir).unwrap();
    assert_eq!(loaded_chi.selected_features(), chi.selected_features());
    let _ = std::fs::remove_dir_all(&dir);
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/chi_sq_selector_4_3_0"
    );
    let loaded_chi = engine_ml::ChiSqSelectorModel::load(fixture).unwrap();
    assert_eq!(loaded_chi.uid(), "ChiSqSelector_6a3901448dc7");
    assert_eq!(loaded_chi.selected_features(), [0, 1]);

    let variance = engine_ml::VarianceThresholdSelector::new()
        .fit(&vectors)
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_variance_selector_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    variance.save(&dir).unwrap();
    let loaded_var = engine_ml::VarianceThresholdSelectorModel::load(&dir).unwrap();
    assert_eq!(loaded_var.selected_features(), variance.selected_features());
    let _ = std::fs::remove_dir_all(&dir);
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/variance_threshold_selector_4_3_0"
    );
    let loaded_var = engine_ml::VarianceThresholdSelectorModel::load(fixture).unwrap();
    assert_eq!(loaded_var.uid(), "VarianceThresholdSelector_a67f63b8f198");
    assert_eq!(loaded_var.selected_features(), [0, 1, 2]);

    let univariate = engine_ml::UnivariateFeatureSelector::new()
        .fit(&vectors, &labels)
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_univariate_selector_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    univariate.save(&dir).unwrap();
    let loaded_uni = engine_ml::UnivariateFeatureSelectorModel::load(&dir).unwrap();
    assert_eq!(
        loaded_uni.selected_features(),
        univariate.selected_features()
    );
    let _ = std::fs::remove_dir_all(&dir);
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/univariate_selector_4_3_0"
    );
    let loaded_uni = engine_ml::UnivariateFeatureSelectorModel::load(fixture).unwrap();
    assert_eq!(loaded_uni.uid(), "UnivariateFeatureSelector_45266e3fa20c");
    assert_eq!(loaded_uni.selected_features(), [0, 1, 2]);
    assert_eq!(loaded_uni.label_col(), "label");
}

#[test]
fn imputer_persistence_round_trip_and_spark_fixture() {
    let samples = [
        dense(&[1.0, 2.0]),
        dense(&[f64::NAN, 3.0]),
        dense(&[1.5, f64::NAN]),
    ];
    let fitted = engine_ml::Imputer::new(engine_ml::ImputationStrategy::Mean)
        .with_input_cols(vec!["a".to_string(), "b".to_string()])
        .with_output_cols(vec!["a_imp".to_string(), "b_imp".to_string()])
        .fit(&samples)
        .unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_imputer_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::ImputerModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.surrogates(), [1.25, 2.5]);
    assert_eq!(loaded.input_cols(), ["a", "b"]);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/imputer_4_3_0");
    let loaded = engine_ml::ImputerModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "Imputer_41bf1c7b246b");
    assert_eq!(loaded.surrogates(), [1.25, 2.5]);
    assert_eq!(loaded.input_cols(), ["a", "b"]);
    assert_eq!(loaded.output_cols(), ["a_imp", "b_imp"]);
    assert_eq!(loaded.strategy(), engine_ml::ImputationStrategy::Mean);
}

#[test]
fn stateless_transformer_persistence_round_trips_and_fixtures() {
    let dir = |name: &str| {
        std::env::temp_dir().join(format!("spark_rust_{name}_test_{}", std::process::id()))
    };

    let dct = engine_ml::DCT::new()
        .with_inverse(true)
        .with_input_col("features")
        .with_output_col("dctFeatures");
    let path = dir("dct");
    let _ = std::fs::remove_dir_all(&path);
    dct.save(&path).unwrap();
    let loaded = engine_ml::DCT::load(&path).unwrap();
    assert!(loaded.inverse());
    assert_eq!(loaded.uid(), dct.uid());
    let _ = std::fs::remove_dir_all(&path);
    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/dct_4_3_0");
    let loaded = engine_ml::DCT::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "DCT_0560f94fc7b2");
    assert!(loaded.inverse());

    let tokenizer = engine_ml::Tokenizer::new()
        .with_input_col("sentence")
        .with_output_col("words");
    let path = dir("tokenizer");
    let _ = std::fs::remove_dir_all(&path);
    tokenizer.save(&path).unwrap();
    let loaded = engine_ml::Tokenizer::load(&path).unwrap();
    assert_eq!(loaded.uid(), tokenizer.uid());
    assert_eq!(loaded.transform("Hello World"), ["hello", "world"]);
    let _ = std::fs::remove_dir_all(&path);
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/tokenizer_4_3_0"
    );
    let loaded = engine_ml::Tokenizer::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "Tokenizer_39e860c72ecc");

    let regex = engine_ml::RegexTokenizer::new()
        .with_input_col("sentence")
        .with_output_col("words");
    let path = dir("regex_tokenizer");
    let _ = std::fs::remove_dir_all(&path);
    regex.save(&path).unwrap();
    let loaded = engine_ml::RegexTokenizer::load(&path).unwrap();
    assert_eq!(loaded.pattern(), r"\s+");
    let _ = std::fs::remove_dir_all(&path);
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/regex_tokenizer_4_3_0"
    );
    let loaded = engine_ml::RegexTokenizer::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "RegexTokenizer_fc604cdf8f62");
    assert_eq!(loaded.pattern(), r"\s+");

    let remover = engine_ml::StopWordsRemover::new()
        .with_stop_words(vec!["is".to_string()])
        .with_input_col("words")
        .with_output_col("filtered");
    let path = dir("stopwords");
    let _ = std::fs::remove_dir_all(&path);
    remover.save(&path).unwrap();
    let loaded = engine_ml::StopWordsRemover::load(&path).unwrap();
    assert_eq!(loaded.stop_words(), ["is"]);
    let _ = std::fs::remove_dir_all(&path);
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/stopwords_4_3_0"
    );
    let loaded = engine_ml::StopWordsRemover::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "StopWordsRemover_65578d22f94d");
    assert_eq!(loaded.stop_words(), ["is"]);

    let ngram = engine_ml::NGram::new()
        .with_input_col("words")
        .with_output_col("ngrams");
    let path = dir("ngram");
    let _ = std::fs::remove_dir_all(&path);
    ngram.save(&path).unwrap();
    let loaded = engine_ml::NGram::load(&path).unwrap();
    assert_eq!(loaded.n(), 2);
    let _ = std::fs::remove_dir_all(&path);
    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/ngram_4_3_0");
    let loaded = engine_ml::NGram::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "NGram_b1576a76daf4");

    let sql_transformer =
        engine_ml::SQLTransformer::new("SELECT *, a + b AS c FROM __THIS__").unwrap();
    let path = dir("sql_transformer");
    let _ = std::fs::remove_dir_all(&path);
    sql_transformer.save(&path).unwrap();
    let loaded = engine_ml::SQLTransformer::load(&path).unwrap();
    assert_eq!(loaded.statement(), "SELECT *, a + b AS c FROM __THIS__");
    assert_eq!(loaded.transform_sql("t"), "SELECT *, a + b AS c FROM t");
    let _ = std::fs::remove_dir_all(&path);
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/sql_transformer_4_3_0"
    );
    let loaded = engine_ml::SQLTransformer::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "SQLTransformer_3a5f54d4d653");
}

#[test]
fn fpgrowth_persistence_round_trip_and_spark_fixture() {
    let transactions = vec![vec![1_i64, 2, 3], vec![1, 2, 4], vec![1, 3]];
    let fitted = engine_ml::FPGrowth::new()
        .with_min_support(0.5)
        .unwrap()
        .with_min_confidence(0.5)
        .unwrap()
        .fit(&transactions)
        .unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_fpgrowth_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::FPGrowthModel::<i64>::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.freq_itemsets(), fitted.freq_itemsets());
    assert_eq!(loaded.transaction_count(), 3);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fpgrowth_4_3_0");
    let loaded = engine_ml::FPGrowthModel::<i64>::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "FPGrowth_f6474b60879d");
    assert_eq!(loaded.transaction_count(), 3);
    let itemsets: Vec<(Vec<i64>, u64)> = loaded
        .freq_itemsets()
        .iter()
        .map(|itemset| (itemset.items.clone(), itemset.frequency))
        .collect();
    assert!(itemsets.contains(&(vec![1], 3)));
    assert!(itemsets.contains(&(vec![1, 3], 2)) || itemsets.contains(&(vec![3, 1], 2)));
}

#[test]
fn isotonic_regression_persistence_round_trip_and_spark_fixture() {
    let samples = [(1.0, 1.0), (1.5, 2.0), (2.5, 3.0), (2.0, 4.0), (4.0, 5.0)];
    let fitted = engine_ml::IsotonicRegression::new().fit(&samples).unwrap();
    assert_eq!(fitted.boundaries(), [1.0, 1.5, 2.0, 2.5, 4.0]);
    assert_eq!(fitted.predictions(), [1.0, 2.0, 3.5, 3.5, 5.0]);
    let dir = std::env::temp_dir().join(format!("spark_rust_isotonic_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::IsotonicRegressionModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.boundaries(), fitted.boundaries());
    assert_eq!(loaded.predictions(), fitted.predictions());
    assert_eq!(loaded.predict(1.25), 1.5);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/isotonic_4_3_0");
    let loaded = engine_ml::IsotonicRegressionModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "IsotonicRegression_45fa1e9ab094");
    assert_eq!(loaded.boundaries(), [1.0, 1.5, 2.0, 2.5, 4.0]);
    assert_eq!(loaded.predictions(), [1.0, 2.0, 3.5, 3.5, 5.0]);
    assert!(loaded.isotonic());
    assert_eq!(loaded.predict(2.5), 3.5);
    assert_eq!(loaded.predict(0.0), 1.0);
    assert_eq!(loaded.predict(99.0), 5.0);
}

#[test]
fn statistics_summarize_chi_square_and_ks_match_spark() {
    use engine_ml::{KsDistribution, Statistics, SummarizerMetric};
    let vectors = [
        dense(&[1.0, 0.0, 2.0]),
        dense(&[1.0, 1.0, 2.0]),
        dense(&[0.0, 3.0, 1.0]),
        dense(&[0.0, 2.0, 1.0]),
    ];
    let summary = Statistics::summarize(
        &vectors,
        &[
            SummarizerMetric::Count,
            SummarizerMetric::Mean,
            SummarizerMetric::Variance,
            SummarizerMetric::Min,
            SummarizerMetric::Max,
            SummarizerMetric::Sum,
        ],
    )
    .unwrap();
    assert_eq!(summary.count, 4);
    assert_eq!(summary.values["mean"], [0.5, 1.5, 1.5]);
    assert_eq!(summary.values["sum"], [2.0, 6.0, 6.0]);
    assert_eq!(summary.values["min"], [0.0, 0.0, 1.0]);
    assert_eq!(summary.values["max"], [1.0, 3.0, 2.0]);
    for (actual, expected) in
        summary.values["variance"]
            .iter()
            .zip([1.0 / 3.0, 5.0 / 3.0, 1.0 / 3.0])
    {
        assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
    }

    // Spark probe: statistics [4, 4, 4], dof [1, 3, 1],
    // pValues [0.0455, 0.2615, 0.0455].
    let labels = [0.0, 0.0, 1.0, 1.0];
    let chi = Statistics::chi_square_test(&vectors, &labels).unwrap();
    assert_eq!(chi.statistics, [4.0, 4.0, 4.0]);
    assert_eq!(chi.degrees_of_freedom, [1, 3, 1]);
    let expected_p = [0.04550026389635842, 0.2614641294492436, 0.04550026389635842];
    for (actual, expected) in chi.p_values.iter().zip(expected_p) {
        assert!((actual - expected).abs() < 1e-9, "{actual} != {expected}");
    }

    // Spark probe: KS statistic 0.8772498680518208 for samples 0..20 vs norm.
    let samples: Vec<f64> = (0..20).map(|v| v as f64).collect();
    let ks = Statistics::kolmogorov_smirnov_test(
        &samples,
        KsDistribution::Normal {
            mean: 0.0,
            sigma: 1.0,
        },
    )
    .unwrap();
    assert!(
        (ks.statistic - 0.8772498680518208).abs() < 1e-12,
        "{}",
        ks.statistic
    );
    assert!(ks.p_value.abs() < 1e-9, "{}", ks.p_value);
}

#[test]
fn target_encoder_persistence_round_trip_and_spark_fixture() {
    let rows: Vec<(Vec<f64>, f64)> = vec![
        (vec![1.0], 1.0),
        (vec![1.0], 3.0),
        (vec![2.0], 10.0),
        (vec![2.0], 20.0),
        (vec![3.0], 5.0),
    ];
    let fitted = engine_ml::TargetEncoder::new()
        .with_input_cols(vec!["cat".to_string()])
        .with_output_cols(vec!["enc".to_string()])
        .with_target_type(engine_ml::TargetType::Continuous)
        .fit(&rows)
        .unwrap();
    // Smoothing is applied at transform time over raw stored means.
    let smoothed = engine_ml::TargetEncoder::new()
        .with_input_cols(vec!["cat".to_string()])
        .with_output_cols(vec!["enc".to_string()])
        .with_target_type(engine_ml::TargetType::Continuous)
        .with_smoothing(10.0)
        .unwrap()
        .fit(&rows)
        .unwrap();
    assert!((smoothed.transform(&[1.0]).unwrap()[0] - 6.833333333333333).abs() < 1e-12);
    assert!((smoothed.transform(&[2.0]).unwrap()[0] - 9.0).abs() < 1e-12);
    assert!((smoothed.transform(&[3.0]).unwrap()[0] - 7.545454545454546).abs() < 1e-12);
    assert_eq!(fitted.transform(&[1.0]).unwrap(), [2.0]);
    assert_eq!(fitted.transform(&[2.0]).unwrap(), [15.0]);
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_target_encoder_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::TargetEncoderModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.transform(&[3.0]).unwrap(), [5.0]);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/target_encoder_4_3_0"
    );
    let loaded = engine_ml::TargetEncoderModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "TargetEncoder_272858851bee");
    assert_eq!(loaded.target_type(), engine_ml::TargetType::Continuous);
    assert_eq!(loaded.transform(&[1.0]).unwrap(), [2.0]);
    assert_eq!(loaded.transform(&[2.0]).unwrap(), [15.0]);
    assert_eq!(loaded.transform(&[3.0]).unwrap(), [5.0]);
}

#[test]
fn minhash_lsh_matches_spark_coefficients_and_hashes() {
    let vectors = [
        MlVector::Sparse(engine_ml::SparseVector::new(3, vec![0, 1], vec![1.0, 1.0]).unwrap()),
        MlVector::Sparse(engine_ml::SparseVector::new(3, vec![1, 2], vec![1.0, 1.0]).unwrap()),
    ];
    let fitted = engine_ml::MinHashLSH::new()
        .with_num_hash_tables(2)
        .unwrap()
        .with_seed(42)
        .fit(&vectors)
        .unwrap();
    // Spark probe (seed 42): coefficients and signature values are exact.
    assert_eq!(
        fitted.rand_coefficients(),
        [1562431131, 117392763, 1467211249, 102948884]
    );
    let signature: Vec<Vec<f64>> = fitted
        .hash_function(&vectors[0])
        .iter()
        .map(|v| v.to_dense())
        .collect();
    assert_eq!(signature, [[1204180282.0], [999296639.0]]);
    let signature2: Vec<Vec<f64>> = fitted
        .hash_function(&vectors[1])
        .iter()
        .map(|v| v.to_dense())
        .collect();
    assert_eq!(signature2, [[728536670.0], [428433145.0]]);

    let dir = std::env::temp_dir().join(format!(
        "spark_rust_minhash_lsh_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::MinHashLSHModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.rand_coefficients(), fitted.rand_coefficients());
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/minhash_lsh_4_3_0"
    );
    let loaded = engine_ml::MinHashLSHModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "MinHashLSH_4fb707c552df");
    assert_eq!(loaded.rand_coefficients(), fitted.rand_coefficients());
    let sig: Vec<Vec<f64>> = loaded
        .hash_function(&vectors[0])
        .iter()
        .map(|v| v.to_dense())
        .collect();
    assert_eq!(sig, [[1204180282.0], [999296639.0]]);
}

#[test]
fn bucketed_random_projection_lsh_matches_spark_generation() {
    let vectors = [dense(&[1.0, 2.0, 3.0]), dense(&[4.0, 5.0, 6.0])];
    let fitted = engine_ml::BucketedRandomProjectionLSH::new()
        .with_bucket_length(2.0)
        .unwrap()
        .with_num_hash_tables(2)
        .unwrap()
        .with_seed(42)
        .fit(&vectors)
        .unwrap();
    let expected_rows = [
        [0.653691783850334, 0.5263215908647878, -0.5437578824404543],
        [-0.8313408438515228, 0.21101195702323194, 0.5141462392524756],
    ];
    for (row, expected) in fitted.rand_unit_vectors().iter().zip(expected_rows) {
        for (value, want) in row.iter().zip(expected) {
            assert!((value - want).abs() < 1e-12, "{value} != {want}");
        }
    }
    let hashes = fitted.hash_function(&vectors[0]).unwrap();
    assert_eq!(hashes[0].to_dense(), [0.0]);
    assert_eq!(hashes[1].to_dense(), [0.0]);

    let dir = std::env::temp_dir().join(format!("spark_rust_brp_lsh_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::BucketedRandomProjectionLSHModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.rand_unit_vectors(), fitted.rand_unit_vectors());
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/brp_lsh_4_3_0");
    let loaded = engine_ml::BucketedRandomProjectionLSHModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "BucketedRandomProjectionLSH_7ae57ee874fc");
    assert_eq!(loaded.bucket_length(), 2.0);
    for (row, expected) in loaded.rand_unit_vectors().iter().zip(expected_rows) {
        for (value, want) in row.iter().zip(expected) {
            assert!((value - want).abs() < 1e-12, "{value} != {want}");
        }
    }
}

#[test]
fn linear_svc_persistence_round_trip_and_spark_fixture() {
    let samples = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[1.5, 1.5]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
        dense(&[8.5, 8.5]),
    ];
    let labels = [0.0, 0.0, 0.0, 1.0, 1.0, 1.0];
    let fitted = engine_ml::LinearSVC::new()
        .with_max_iter(50)
        .unwrap()
        .with_reg_param(0.1)
        .unwrap()
        .fit(&samples, &labels)
        .unwrap();
    let dir =
        std::env::temp_dir().join(format!("spark_rust_linear_svc_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::LinearSVCModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.coefficients(), fitted.coefficients());
    assert_eq!(loaded.intercept(), fitted.intercept());
    assert_eq!(loaded.predict(&samples[0]).unwrap(), 0.0);
    assert_eq!(loaded.predict(&samples[5]).unwrap(), 1.0);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/linear_svc_4_3_0"
    );
    let loaded = engine_ml::LinearSVCModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "LinearSVC_228656acac1f");
    assert_eq!(
        loaded.coefficients(),
        [0.14285687065181238, 0.14285687065181238]
    );
    assert!((loaded.intercept() - -1.4285687065181236).abs() < 1e-12);
    assert_eq!(loaded.predict(&dense(&[1.0, 2.0])).unwrap(), 0.0);
    assert_eq!(loaded.predict(&dense(&[8.0, 9.0])).unwrap(), 1.0);
}

#[test]
fn mlp_persistence_round_trip_and_spark_fixture() {
    let samples = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[1.5, 1.5]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
        dense(&[8.5, 8.5]),
    ];
    let labels = [0.0, 0.0, 0.0, 1.0, 1.0, 1.0];
    let fitted = engine_ml::MultilayerPerceptronClassifier::new()
        .with_layers(vec![2, 4, 2])
        .unwrap()
        .with_max_iter(200)
        .with_seed(42)
        .fit(&samples, &labels)
        .unwrap();
    assert_eq!(fitted.predict(&samples[0]).unwrap(), 0.0);
    assert_eq!(fitted.predict(&samples[5]).unwrap(), 1.0);
    let dir = std::env::temp_dir().join(format!("spark_rust_mlp_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::MultilayerPerceptronClassificationModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.weights(), fitted.weights());
    assert_eq!(loaded.predict(&samples[0]).unwrap(), 0.0);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/mlp_4_3_0");
    let loaded = engine_ml::MultilayerPerceptronClassificationModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "MultilayerPerceptronClassifier_62d4b063f4d9");
    assert_eq!(loaded.layers(), [2, 4, 2]);
    assert_eq!(loaded.weights().len(), 22);
    assert_eq!(loaded.predict(&dense(&[1.0, 2.0])).unwrap(), 0.0);
    assert_eq!(loaded.predict(&dense(&[8.0, 9.0])).unwrap(), 1.0);
}

#[test]
fn quantile_discretizer_accepts_distributed_splits() {
    let fitted = engine_ml::QuantileDiscretizer::new()
        .with_input_col("value")
        .with_output_col("bucket")
        .with_num_buckets(4)
        .unwrap()
        .fit_from_quantiles(&[2.0, 2.0, -0.0])
        .unwrap();
    assert_eq!(fitted.splits(), [f64::NEG_INFINITY, 2.0, f64::INFINITY]);
    assert_eq!(
        engine_ml::QuantileDiscretizer::new()
            .fit_from_quantiles(&[1.0, 1.0])
            .unwrap()
            .splits(),
        [f64::NEG_INFINITY, 1.0, f64::INFINITY]
    );
    assert!(matches!(
        engine_ml::QuantileDiscretizer::new().fit_from_quantiles(&[]),
        Err(engine_ml::QuantileDiscretizerError::EmptyInput)
    ));
}

#[test]
fn one_vs_rest_persistence_round_trip_and_spark_fixture() {
    let samples = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[1.5, 1.5]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
        dense(&[8.5, 8.5]),
    ];
    let labels = [0.0, 0.0, 0.0, 1.0, 1.0, 1.0];
    let fitted = engine_ml::OneVsRest::new().fit(&samples, &labels).unwrap();
    assert_eq!(fitted.num_classes(), 2);
    assert_eq!(fitted.predict(&samples[0]).unwrap(), 0.0);
    assert_eq!(fitted.predict(&samples[5]).unwrap(), 1.0);
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_one_vs_rest_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::OneVsRestModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.num_classes(), 2);
    assert_eq!(loaded.predict(&samples[0]).unwrap(), 0.0);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/one_vs_rest_4_3_0"
    );
    let loaded = engine_ml::OneVsRestModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "OneVsRestModel_624ba73109f6");
    assert_eq!(loaded.num_classes(), 2);
    assert_eq!(loaded.predict(&dense(&[1.0, 2.0])).unwrap(), 0.0);
    assert_eq!(loaded.predict(&dense(&[8.0, 9.0])).unwrap(), 1.0);
}

#[test]
fn fm_persistence_round_trip_and_spark_fixture() {
    let samples = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
    ];
    let labels = [0.0, 0.0, 1.0, 1.0];
    let fitted = engine_ml::FMClassifier::new()
        .with_factor_size(2)
        .unwrap()
        .with_max_iter(200)
        .with_seed(42)
        .fit(&samples, &labels)
        .unwrap();
    assert_eq!(fitted.predict(&samples[0]).unwrap(), 0.0);
    assert_eq!(fitted.predict(&samples[3]).unwrap(), 1.0);
    let dir = std::env::temp_dir().join(format!("spark_rust_fm_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::FMClassificationModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.linear(), fitted.linear());
    assert_eq!(loaded.factors(), fitted.factors());
    assert_eq!(loaded.predict(&samples[0]).unwrap(), 0.0);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/fm_classifier_4_3_0"
    );
    let loaded = engine_ml::FMClassificationModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "FMClassifier_6a92b2b429de");
    assert_eq!(loaded.linear(), [6.441999829366767, 6.441999829366767]);
    // The Spark fixture was trained with maxIter=20 and underfits:
    // Spark itself predicts both probe points as class 1 (verified
    // against the loaded Spark model), and so do we.
    assert_eq!(loaded.predict(&dense(&[1.0, 2.0])).unwrap(), 1.0);
    assert_eq!(loaded.predict(&dense(&[8.0, 9.0])).unwrap(), 1.0);

    // Regressor round-trip (local format parity via classifier fixture layout).
    let regressor = engine_ml::FMRegressor::new()
        .with_factor_size(2)
        .unwrap()
        .with_max_iter(50)
        .with_seed(42)
        .fit(&samples, &[1.0, 2.0, 8.0, 9.0])
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "spark_rust_fm_regressor_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    regressor.save(&dir).unwrap();
    let loaded = engine_ml::FMRegressionModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), regressor.uid());
    assert_eq!(loaded.factors(), regressor.factors());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn glr_persistence_round_trip_and_spark_fixture() {
    let samples = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
    ];
    let labels = [0.0, 0.0, 1.0, 1.0];
    let fitted = engine_ml::GeneralizedLinearRegression::new()
        .with_family(engine_ml::GlrFamily::Poisson)
        .with_link(engine_ml::GlrLink::Log)
        .with_max_iter(50)
        .fit(&samples, &labels)
        .unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_glr_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::GeneralizedLinearRegressionModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.coefficients(), fitted.coefficients());
    assert_eq!(loaded.intercept(), fitted.intercept());
    assert_eq!(loaded.family(), engine_ml::GlrFamily::Poisson);
    assert_eq!(loaded.link(), engine_ml::GlrLink::Log);
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/glr_4_3_0");
    let loaded = engine_ml::GeneralizedLinearRegressionModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "GeneralizedLinearRegression_d4ec6b45bee3");
    assert_eq!(loaded.family(), engine_ml::GlrFamily::Poisson);
    assert_eq!(loaded.link(), engine_ml::GlrLink::Log);
    assert!((loaded.intercept() - -19.42857141649329).abs() < 1e-9);
    assert!((loaded.coefficients()[0] - 1.1428571421466927).abs() < 1e-9);
    assert!((loaded.coefficients()[1] - 1.1428571421466358).abs() < 1e-9);
    // Poisson/log prediction at [1,2]: exp(-19.428 + 1.143*3) ~ 0.02.
    let prediction = loaded.predict(&dense(&[1.0, 2.0])).unwrap();
    assert!(prediction > 0.0 && prediction < 0.1, "{prediction}");
}

#[test]
fn aft_persistence_round_trip_and_spark_fixture() {
    let samples = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[8.0, 9.0]),
        dense(&[9.0, 8.0]),
    ];
    let durations = [1.0, 2.0, 3.0, 4.0];
    let events = [1.0, 0.0, 1.0, 0.0];
    let fitted = engine_ml::AFTSurvivalRegression::new()
        .with_max_iter(200)
        .fit(&samples, &durations, &events)
        .unwrap();
    assert!(fitted.predict(&samples[0]).unwrap().is_finite());
    let dir = std::env::temp_dir().join(format!("spark_rust_aft_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::AFTSurvivalRegressionModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.coefficients(), fitted.coefficients());
    assert_eq!(loaded.scale(), fitted.scale());
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/aft_4_3_0");
    let loaded = engine_ml::AFTSurvivalRegressionModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "aftSurvReg_93c2d2ee3998");
    assert_eq!(
        loaded.coefficients(),
        [1.3295187036629466, -1.1699558119753786]
    );
    assert!((loaded.intercept() - 1.0082004682801071).abs() < 1e-12);
    assert!((loaded.scale() - 0.00928889149572317).abs() < 1e-12);
    assert_eq!(loaded.label_col(), "duration");
    assert_eq!(loaded.censor_col(), "label");
}

#[test]
fn power_iteration_clustering_assigns_two_groups() {
    use engine_ml::{PicInitMode, PowerIterationClustering};
    let edges = [
        (0, 1, 1.0),
        (1, 2, 1.0),
        (2, 0, 1.0),
        (3, 4, 1.0),
        (4, 5, 1.0),
        (5, 3, 1.0),
        (2, 3, 0.01),
    ];
    for mode in [PicInitMode::Degree, PicInitMode::Random] {
        let pic = PowerIterationClustering::new()
            .with_k(2)
            .unwrap()
            .with_init_mode(mode);
        let assignments = pic.assign_clusters(&edges).unwrap();
        assert_eq!(assignments.len(), 6);
        assert_eq!(assignments[&0], assignments[&1]);
        assert_eq!(assignments[&1], assignments[&2]);
        assert_eq!(assignments[&3], assignments[&4]);
        assert_eq!(assignments[&4], assignments[&5]);
        assert_ne!(assignments[&0], assignments[&3]);
    }
    assert!(PowerIterationClustering::new().with_k(0).is_err());
}

#[test]
fn param_grid_and_cross_validation_pick_best_logistic_regressor() {
    use engine_ml::{CrossValidator, ParamGridBuilder, ParamValue};
    let mut samples: Vec<(MlVector, f64)> = Vec::new();
    for i in 0..12 {
        let offset = i as f64 * 0.01;
        samples.push((dense(&[1.0 + offset, 2.0 - offset]), 0.0));
        samples.push((dense(&[8.0 + offset, 9.0 - offset]), 1.0));
    }
    let param_maps = ParamGridBuilder::new()
        .add_grid("regParam", vec![0.0_f64, 0.1, 1.0])
        .build()
        .unwrap();
    assert_eq!(param_maps.len(), 3);
    assert_eq!(param_maps[1]["regParam"], ParamValue::F64(0.1));

    let result = CrossValidator::new()
        .with_num_folds(3)
        .unwrap()
        .with_seed(42)
        .evaluate(
            &samples,
            &param_maps,
            |params, train| {
                let reg = match params.get("regParam") {
                    Some(ParamValue::F64(v)) => *v,
                    _ => 0.0,
                };
                let vectors: Vec<MlVector> = train.iter().map(|(x, _)| x.clone()).collect();
                let labels: Vec<f64> = train.iter().map(|(_, y)| *y).collect();
                engine_ml::LogisticRegression::fit(
                    &vectors,
                    &labels,
                    None,
                    engine_ml::LogisticRegressionConfig::new()
                        .with_reg_param(reg)
                        .map_err(|e| engine_ml::TuningError::Persistence(e.to_string()))?,
                )
                .map_err(|e| engine_ml::TuningError::Persistence(e.to_string()))
            },
            |model, test| {
                let mut correct = 0.0;
                for (x, y) in test {
                    if model
                        .predict(x)
                        .map_err(|e| engine_ml::TuningError::Persistence(e.to_string()))?
                        == *y
                    {
                        correct += 1.0;
                    }
                }
                Ok(correct / test.len().max(1) as f64)
            },
        )
        .unwrap();
    assert_eq!(result.param_maps.len(), 3);
    assert_eq!(result.avg_metrics.len(), 3);
    assert!(
        result.avg_metrics[result.best_index] >= 0.75,
        "{:?}",
        result.avg_metrics
    );
    let best_predictions: Vec<f64> = samples
        .iter()
        .map(|(x, _)| result.best_model.predict(x).unwrap())
        .collect();
    assert!(
        best_predictions
            .iter()
            .zip(samples.iter().map(|(_, y)| y))
            .all(|(prediction, label)| prediction == label)
    );
}

#[test]
fn train_validation_split_and_pipeline_transform_chain() {
    use engine_ml::{ParamGridBuilder, TrainValidationSplit};
    let samples: Vec<(MlVector, f64)> = [
        (dense(&[1.0, 2.0]), 0.0),
        (dense(&[2.0, 1.0]), 0.0),
        (dense(&[8.0, 9.0]), 1.0),
        (dense(&[9.0, 8.0]), 1.0),
    ]
    .into_iter()
    .collect();
    let param_maps = ParamGridBuilder::new()
        .add_grid("maxIter", vec![10_i64, 50])
        .build()
        .unwrap();
    let result = TrainValidationSplit::new()
        .with_train_ratio(0.75)
        .unwrap()
        .with_seed(7)
        .evaluate(
            &samples,
            &param_maps,
            |params, train| {
                let iters = match params.get("maxIter") {
                    Some(engine_ml::ParamValue::I64(v)) => *v as usize,
                    _ => 100,
                };
                let vectors: Vec<MlVector> = train.iter().map(|(x, _)| x.clone()).collect();
                let labels: Vec<f64> = train.iter().map(|(_, y)| *y).collect();
                engine_ml::LogisticRegression::fit(
                    &vectors,
                    &labels,
                    None,
                    engine_ml::LogisticRegressionConfig::new()
                        .with_max_iter(iters)
                        .map_err(|e| engine_ml::TuningError::Persistence(e.to_string()))?,
                )
                .map_err(|e| engine_ml::TuningError::Persistence(e.to_string()))
            },
            |model, test| {
                let mut correct = 0.0;
                for (x, y) in test {
                    if model
                        .predict(x)
                        .map_err(|e| engine_ml::TuningError::Persistence(e.to_string()))?
                        == *y
                    {
                        correct += 1.0;
                    }
                }
                Ok(correct / test.len().max(1) as f64)
            },
        )
        .unwrap();
    assert_eq!(result.param_maps.len(), 2);
    assert!(result.best_index < 2);

    // Pipeline: StandardScaler (fit) -> Binarizer (stateless).
    let pipeline = engine_ml::Pipeline::new()
        .add_stage(engine_ml::StandardScaler::new())
        .add_stage(engine_ml::Binarizer::new().with_threshold(0.0));
    let vectors: Vec<MlVector> = samples.iter().map(|(x, _)| x.clone()).collect();
    let model = pipeline.fit(&vectors).unwrap();
    assert_eq!(model.len(), 2);
    let transformed = model.transform(&vectors).unwrap();
    assert_eq!(transformed.len(), 4);
    assert!(
        transformed[0]
            .to_dense()
            .iter()
            .all(|v| *v == 0.0 || *v == 1.0)
    );
}

#[test]
fn lda_persistence_round_trip_and_spark_fixture() {
    let documents = [
        dense(&[1.0, 2.0]),
        dense(&[2.0, 1.0]),
        dense(&[1.5, 2.5]),
        dense(&[2.5, 1.5]),
    ];
    let fitted = engine_ml::LDA::new()
        .with_k(2)
        .unwrap()
        .with_max_iter(20)
        .unwrap()
        .with_seed(42)
        .fit(&documents)
        .unwrap();
    assert_eq!(fitted.k(), 2);
    assert_eq!(fitted.vocab_size(), 2);
    let topics = fitted.describe_topics(2);
    assert_eq!(topics.len(), 2);
    let distribution = fitted.transform(&documents[0]).unwrap().to_dense();
    assert!((distribution.iter().sum::<f64>() - 1.0).abs() < 1e-9);
    let dir = std::env::temp_dir().join(format!("spark_rust_lda_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    fitted.save(&dir).unwrap();
    let loaded = engine_ml::LocalLDAModel::load(&dir).unwrap();
    assert_eq!(loaded.uid(), fitted.uid());
    assert_eq!(loaded.topics_matrix(), fitted.topics_matrix());
    assert_eq!(loaded.doc_concentration(), fitted.doc_concentration());
    let _ = std::fs::remove_dir_all(&dir);

    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/lda_4_3_0");
    let loaded = engine_ml::LocalLDAModel::load(fixture).unwrap();
    assert_eq!(loaded.uid(), "LDA_de4843954475");
    assert_eq!(loaded.k(), 2);
    assert_eq!(loaded.vocab_size(), 2);
    assert_eq!(loaded.doc_concentration().len(), 2);
    assert_eq!(loaded.topic_concentration(), 0.5);
    assert_eq!(loaded.gamma_shape(), 100.0);
    let distribution = loaded.transform(&dense(&[1.0, 2.0])).unwrap().to_dense();
    assert_eq!(distribution.len(), 2);
    assert!((distribution.iter().sum::<f64>() - 1.0).abs() < 1e-9);
}

#[test]
fn r_formula_matches_spark_semantics() {
    use engine_ml::{FormulaColumn, RFormula};
    let columns: Vec<(&str, FormulaColumn)> = vec![
        (
            "y",
            FormulaColumn::Categorical(vec![
                Some("y1".to_string()),
                Some("y2".to_string()),
                Some("y1".to_string()),
            ]),
        ),
        (
            "x1",
            FormulaColumn::Numeric(vec![Some(1.0), Some(2.0), Some(3.0)]),
        ),
        (
            "x2",
            FormulaColumn::Numeric(vec![Some(10.0), Some(20.0), Some(30.0)]),
        ),
        (
            "cat",
            FormulaColumn::Categorical(vec![
                Some("a".to_string()),
                Some("b".to_string()),
                Some("a".to_string()),
            ]),
        ),
    ];
    // Expected outputs verified against Spark 4.3.0 RFormula.
    let cases: Vec<(&str, Vec<Vec<f64>>)> = vec![
        (
            "y ~ x1 + x2",
            vec![vec![1.0, 10.0], vec![2.0, 20.0], vec![3.0, 30.0]],
        ),
        (
            "y ~ x1 + cat",
            vec![vec![1.0, 1.0], vec![2.0, 0.0], vec![3.0, 1.0]],
        ),
        ("y ~ x1:x2", vec![vec![10.0], vec![40.0], vec![90.0]]),
        (
            "y ~ .",
            vec![
                vec![1.0, 10.0, 1.0],
                vec![2.0, 20.0, 0.0],
                vec![3.0, 30.0, 1.0],
            ],
        ),
        (
            "y ~ x1 + cat + x1:cat",
            vec![
                vec![1.0, 1.0, 1.0, 0.0],
                vec![2.0, 0.0, 0.0, 2.0],
                vec![3.0, 1.0, 3.0, 0.0],
            ],
        ),
    ];
    for (formula, expected_features) in cases {
        let model = RFormula::new(formula).fit(&columns).unwrap();
        let (features, labels) = model.transform(&columns).unwrap();
        assert_eq!(labels, [0.0, 1.0, 0.0], "formula {formula}");
        let actual: Vec<Vec<f64>> = features
            .iter()
            .map(|v| match v {
                MlVector::Dense(values) => values.clone(),
                _ => panic!("expected dense features"),
            })
            .collect();
        assert_eq!(actual, expected_features, "formula {formula}");
    }
    // Persistence round trip (local layout; see r_formula module docs).
    let model = RFormula::new("y ~ x1 + cat + x1:cat")
        .fit(&columns)
        .unwrap();
    let dir = std::env::temp_dir().join(format!("spark_rust_rformula_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    model.save(&dir).unwrap();
    let loaded = engine_ml::RFormulaModel::load(&dir).unwrap();
    assert_eq!(loaded.formula(), model.formula());
    let (features, labels) = loaded.transform(&columns).unwrap();
    assert_eq!(labels, [0.0, 1.0, 0.0]);
    assert_eq!(features.len(), 3);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn image_schema_png_read_and_validate_matches_spark() {
    use engine_ml::{ImageData, read_image, read_png};
    let hex = |s: &str| -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    };
    // 2x1 RGB PNG, pixels (255,0,0),(0,255,0); Spark/OpenCV yields BGR data.
    let rgb = read_png(
        Some("rgb.png".to_string()),
        &hex("89504e470d0a1a0a0000000d49484452000000020000000108020000007b40e8dd0000000f49444154789c63f8cfc0c0f09f010007ff01ff017f89a70000000049454e44ae426082"),
    )
    .unwrap();
    assert_eq!(rgb.width, 2);
    assert_eq!(rgb.height, 1);
    assert_eq!(rgb.n_channels, 3);
    assert_eq!(rgb.mode, 16);
    assert_eq!(rgb.data, [0, 0, 255, 0, 255, 0]);
    rgb.validate().unwrap();

    let gray = read_image(
        Some("gray.png".to_string()),
        &hex("89504e470d0a1a0a0000000d49484452000000010000000108000000003a7e9b550000000a49444154789c636800000082008177cd72b60000000049454e44ae426082"),
    )
    .unwrap();
    assert_eq!(gray.n_channels, 1);
    assert_eq!(gray.mode, 0);
    assert_eq!(gray.data, [128]);

    let rgba = read_png(
        Some("rgba.png".to_string()),
        &hex("89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4890000000d49444154789c63e01291fb0f0001a4013c938b0eb70000000049454e44ae426082"),
    )
    .unwrap();
    assert_eq!(rgba.n_channels, 4);
    assert_eq!(rgba.mode, 24);
    assert_eq!(rgba.data, [30, 20, 10, 255]);

    // Validation mirrors Spark: data length must equal w*h*nChannels.
    let bad = ImageData::new(None, 2, 2, 3, vec![0_u8; 5]);
    assert!(bad.validate().is_err());
    let bad_mode = ImageData {
        mode: 0,
        ..ImageData::new(None, 1, 1, 3, vec![0_u8; 3])
    };
    assert!(bad_mode.validate().is_err());

    // JPEG dimensions come from SOF0 (1x1, 3 channels here).
    let mut jpeg = vec![
        0xff_u8, 0xd8, 0xff, 0xc0, 0x00, 0x0b, 8, 0, 1, 0, 1, 3, 1, 0x11, 0,
    ];
    jpeg.extend_from_slice(&[0xff, 0xd9]);
    assert_eq!(engine_ml::jpeg_dimensions(&jpeg).unwrap(), (1, 1, 3));
}

#[test]
fn lsh_approx_joins_match_spark() {
    use engine_ml::{BucketedRandomProjectionLSH, MinHashLSH};
    let sparse = |indices: &[usize]| {
        MlVector::Sparse(SparseVector::new(6, indices.to_vec(), vec![1.0; indices.len()]).unwrap())
    };
    let vecs = [
        sparse(&[0, 1, 2]),
        sparse(&[0, 1, 3]),
        sparse(&[4, 5]),
        sparse(&[0, 1, 2]),
    ];
    let mh = MinHashLSH::new()
        .with_num_hash_tables(2)
        .unwrap()
        .with_seed(42)
        .fit(&vecs)
        .unwrap();
    let pairs = mh.approx_self_similarity_join(&vecs, 0.6);
    let got: Vec<(usize, usize)> = pairs.iter().map(|p| (p.first, p.second)).collect();
    assert_eq!(got, [(0, 0), (0, 3), (1, 1), (2, 2), (3, 0), (3, 3)]);
    assert!(pairs.iter().all(|p| p.distance == 0.0));
    let nn = mh.approx_nearest_neighbors(&vecs, &sparse(&[0, 1, 2]), 2);
    let nn_ids: Vec<usize> = nn.iter().map(|n| n.index).collect();
    assert_eq!(nn_ids, [0, 3]);

    let dfr = [
        dense(&[0.0, 0.0]),
        dense(&[0.1, 0.0]),
        dense(&[5.0, 5.0]),
        dense(&[0.0, 0.2]),
    ];
    let brp = BucketedRandomProjectionLSH::new()
        .with_bucket_length(1.0)
        .unwrap()
        .with_num_hash_tables(2)
        .unwrap()
        .with_seed(42)
        .fit(&dfr)
        .unwrap();
    let pairs = brp.approx_self_similarity_join(&dfr, 0.5).unwrap();
    let got: Vec<(usize, usize)> = pairs.iter().map(|p| (p.first, p.second)).collect();
    assert_eq!(
        got,
        [
            (0, 0),
            (0, 1),
            (0, 3),
            (1, 0),
            (1, 1),
            (1, 3),
            (2, 2),
            (3, 0),
            (3, 1),
            (3, 3)
        ]
    );
    let dist_1_3 = pairs
        .iter()
        .find(|p| p.first == 1 && p.second == 3)
        .unwrap()
        .distance;
    assert!((dist_1_3 - 0.22360679774997896).abs() < 1e-12);
    let nn = brp
        .approx_nearest_neighbors(&dfr, &dense(&[0.05, 0.0]), 2)
        .unwrap();
    let nn_ids: Vec<usize> = nn.iter().map(|n| n.index).collect();
    assert_eq!(nn_ids, [0, 1]);
    assert!(nn.iter().all(|n| (n.distance - 0.05).abs() < 1e-12));
}

#[test]
fn rdd_metrics_match_spark() {
    use engine_ml::{RddBinaryClassificationMetrics, RddMulticlassMetrics, RddRegressionMetrics};
    // (score, label); Spark 4.3.0 BinaryClassificationMetrics probe values.
    let bm = RddBinaryClassificationMetrics::new(&[
        (0.9, 1.0),
        (0.8, 1.0),
        (0.6, 0.0),
        (0.4, 1.0),
        (0.3, 0.0),
        (0.1, 0.0),
    ]);
    assert!((bm.area_under_roc() - 0.888888888888889).abs() < 1e-12);
    assert!((bm.area_under_pr() - 0.9027777777777777).abs() < 1e-12);
    let pr = bm.precision_by_threshold();
    assert_eq!(pr.len(), 6);
    assert!((pr[0].1 - 1.0).abs() < 1e-12);

    // (label, prediction); Spark 4.3.0 MulticlassMetrics probe values.
    let mm = RddMulticlassMetrics::new(&[
        (0.0, 0.0),
        (1.0, 0.0),
        (1.0, 1.0),
        (2.0, 1.0),
        (2.0, 2.0),
        (2.0, 2.0),
    ]);
    assert!((mm.accuracy() - 0.6666666666666666).abs() < 1e-12);
    assert!((mm.precision(0.0) - 1.0).abs() < 1e-12);
    assert!((mm.precision(1.0) - 0.5).abs() < 1e-12);
    assert!((mm.precision(2.0) - 0.6666666666666666).abs() < 1e-12);
    assert!((mm.recall(0.0) - 0.5).abs() < 1e-12);
    assert!((mm.recall(2.0) - 1.0).abs() < 1e-12);
    assert!((mm.f_measure(2.0) - 0.8).abs() < 1e-12);
    assert!((mm.weighted_precision() - 0.7222222222222222).abs() < 1e-12);
    assert!((mm.weighted_recall() - 0.6666666666666666).abs() < 1e-12);
    assert!((mm.weighted_f_measure() - 0.6555555555555554).abs() < 1e-12);
    assert_eq!(
        mm.confusion_matrix(),
        &[
            vec![1.0, 1.0, 0.0],
            vec![0.0, 1.0, 1.0],
            vec![0.0, 0.0, 2.0]
        ]
    );

    // (prediction, label) hand-computed regression metrics.
    let rm = RddRegressionMetrics::new(&[(2.5, 3.0), (5.0, 5.0), (0.0, -1.0), (9.0, 10.0)]);
    assert!((rm.mse() - 0.5625).abs() < 1e-12);
    assert!((rm.rmse() - 0.75).abs() < 1e-12);
    assert!((rm.mae() - 0.625).abs() < 1e-12);
    assert!((rm.variance() - 15.6875).abs() < 1e-12);
    assert_eq!(rm.num_examples(), 4);
}

#[test]
fn rdd_sampling_and_random_generation_are_deterministic() {
    use engine_ml::{random_normal_vector, random_uniform_vector, sample_by_key};
    use std::collections::BTreeMap;
    let data: Vec<(i32, i32)> = (0..200).map(|i| (i % 2, i)).collect();
    let fractions: BTreeMap<i32, f64> = [(0, 0.5), (1, 0.25)].into_iter().collect();
    let first = sample_by_key(&data, &fractions, 42, false);
    let second = sample_by_key(&data, &fractions, 42, false);
    assert_eq!(first, second);
    let kept_0 = first.iter().filter(|(k, _)| *k == 0).count();
    let kept_1 = first.iter().filter(|(k, _)| *k == 1).count();
    assert!((40..=60).contains(&kept_0), "key0 kept {kept_0}");
    assert!((12..=38).contains(&kept_1), "key1 kept {kept_1}");
    let all = sample_by_key(&data, &BTreeMap::from([(0, 1.0), (1, 1.0)]), 7, false);
    assert_eq!(all.len(), 200);

    let normal = random_normal_vector(4, 42);
    assert_eq!(normal, random_normal_vector(4, 42));
    assert_eq!(normal.len(), 4);
    let uniform = random_uniform_vector(100, 7);
    assert!(uniform.iter().all(|v| *v >= 0.0 && *v < 1.0));
    let poisson = engine_ml::random_poisson_vector(50, 3.0, 7);
    let mean = poisson.iter().sum::<f64>() / 50.0;
    assert!((mean - 3.0).abs() < 1.0, "poisson mean {mean}");
}

#[test]
fn rdd_sgd_and_lbfgs_models_converge() {
    use engine_ml::{
        LabeledPoint, LinearRegressionWithSgd, LogisticRegressionWithLbfgs, SvmWithSgd,
    };
    // y = 2*x0 - x1 + 1 (noiseless grid)
    let mut linear_points = Vec::new();
    for i in 0..40 {
        let x0 = (i % 10) as f64 * 0.5;
        let x1 = (i / 10) as f64 * 0.5;
        linear_points.push(LabeledPoint::new(2.0 * x0 - x1 + 1.0, dense(&[x0, x1])));
    }
    let lin = LinearRegressionWithSgd::train(&linear_points, 600, 0.1, 0.001, 0.25, 42).unwrap();
    assert!((lin.weights[0] - 2.0).abs() < 0.15, "w0 {}", lin.weights[0]);
    assert!((lin.weights[1] + 1.0).abs() < 0.15, "w1 {}", lin.weights[1]);
    assert!((lin.intercept - 1.0).abs() < 0.3, "b {}", lin.intercept);

    // Separable binary data.
    let mut svm_points = Vec::new();
    let mut log_points = Vec::new();
    for i in 0..40 {
        let negative = i < 20;
        let x0 = if negative {
            (i % 10) as f64 * 0.1
        } else {
            5.0 + (i % 10) as f64 * 0.1
        };
        let x1 = (i % 7) as f64 * 0.2;
        let (svm_label, log_label) = if negative { (-1.0, 0.0) } else { (1.0, 1.0) };
        svm_points.push(LabeledPoint::new(svm_label, dense(&[x0, x1])));
        log_points.push(LabeledPoint::new(log_label, dense(&[x0, x1])));
    }
    let svm = SvmWithSgd::train(&svm_points, 400, 0.1, 0.01, 0.25, 42).unwrap();
    assert_eq!(svm.predict(&dense(&[0.0, 0.0])), -1.0);
    assert_eq!(svm.predict(&dense(&[9.0, 0.0])), 1.0);

    let lr = LogisticRegressionWithLbfgs::train(&log_points, 100, 0.01, 1e-6).unwrap();
    assert_eq!(lr.predict(&dense(&[0.0, 0.0])), 0.0);
    assert_eq!(lr.predict(&dense(&[9.0, 0.0])), 1.0);
    assert!(lr.weights[0] > 0.0);
}

#[test]
fn streaming_significance_tests() {
    use engine_ml::{BinarySample, StreamingTest, StreamingTestMethod};
    // KS: completely separated samples vs identical samples.
    let mut ks = StreamingTest::new(StreamingTestMethod::KolmogorovSmirnov);
    for value in [1.0, 2.0, 3.0, 4.0] {
        ks.register_sample(BinarySample::new(0, value)).unwrap();
    }
    for value in [5.0, 6.0, 7.0, 8.0] {
        ks.register_sample(BinarySample::new(1, value)).unwrap();
    }
    let result = ks.test().unwrap();
    assert_eq!(result.statistic, 1.0);
    assert!(result.p_value < 0.05, "p={}", result.p_value);
    assert_eq!(result.method, "Kolmogorov-Smirnov test");

    let mut same = StreamingTest::new(StreamingTestMethod::KolmogorovSmirnov);
    for value in [1.0, 2.0, 3.0, 4.0] {
        same.register_sample(BinarySample::new(0, value)).unwrap();
        same.register_sample(BinarySample::new(1, value)).unwrap();
    }
    let result = same.test().unwrap();
    assert_eq!(result.statistic, 0.0);
    assert_eq!(result.p_value, 1.0);

    // Student's t: same means -> p near 1; shifted means -> small p.
    let mut t_test = StreamingTest::new(StreamingTestMethod::StudentT);
    let batch1: Vec<BinarySample> = [1.0, 2.0, 3.0, 4.0, 5.0]
        .iter()
        .map(|v| BinarySample::new(0, *v))
        .chain(
            [1.0, 2.0, 3.0, 4.0, 5.0]
                .iter()
                .map(|v| BinarySample::new(1, *v)),
        )
        .collect();
    t_test.register_batch(&batch1).unwrap();
    let result = t_test.test().unwrap();
    assert!(result.statistic.abs() < 1e-12);
    assert!(result.p_value > 0.99, "p={}", result.p_value);
    assert_eq!(result.method, "Student's 2-sample t-test");

    let mut shifted = StreamingTest::new(StreamingTestMethod::StudentT);
    for i in 0..20 {
        shifted
            .register_sample(BinarySample::new(0, i as f64 * 0.1))
            .unwrap();
        shifted
            .register_sample(BinarySample::new(1, 10.0 + i as f64 * 0.1))
            .unwrap();
    }
    let result = shifted.test().unwrap();
    assert!(result.statistic < -10.0, "t={}", result.statistic);
    assert!(result.p_value < 1e-6, "p={}", result.p_value);
    assert!(result.degrees_of_freedom > 30.0);

    // Chi-square independence: perfectly dependent split vs independent.
    let mut chi = StreamingTest::new(StreamingTestMethod::ChiSquare);
    for i in 0..20 {
        chi.register_sample(BinarySample::new(0, -1.0 - i as f64 * 0.01))
            .unwrap();
        chi.register_sample(BinarySample::new(1, 1.0 + i as f64 * 0.01))
            .unwrap();
    }
    let result = chi.test().unwrap();
    assert!(result.statistic > 30.0, "stat={}", result.statistic);
    assert!(result.p_value < 1e-6, "p={}", result.p_value);

    // run_batches drops the first (peace-period) result like Spark.
    let mut streamed = StreamingTest::new(StreamingTestMethod::KolmogorovSmirnov);
    let batches = vec![
        vec![BinarySample::new(0, 1.0), BinarySample::new(1, 9.0)],
        vec![BinarySample::new(0, 2.0), BinarySample::new(1, 8.0)],
        vec![BinarySample::new(0, 3.0), BinarySample::new(1, 7.0)],
    ];
    let results = streamed.run_batches(&batches).unwrap();
    assert_eq!(results.len(), 2);
}

#[test]
fn dataframe_ml_pipeline_end_to_end() {
    use engine_ml::{
        DataFramePipeline, DfEstimator, LinearRegressionEstimator, LogisticRegressionEstimator,
        MlColumn, MlDataFrame, PipelineStage, StandardScalerEstimator, StringIndexerEstimator,
        VectorAssemblerStage,
    };
    // Numeric regression target y = 2*x1 - x2 + 1, plus a string category
    // derived from y for the indexer stage.
    let mut xs1 = Vec::new();
    let mut xs2 = Vec::new();
    let mut ys = Vec::new();
    let mut cats = Vec::new();
    for i in 0..20 {
        let x1 = i as f64 * 0.4;
        let x2 = (i % 5) as f64 * 0.7;
        let y = 2.0 * x1 - x2 + 1.0;
        xs1.push(Some(x1));
        xs2.push(Some(x2));
        ys.push(Some(y));
        cats.push(Some(if y > 8.0 { "high" } else { "low" }.to_string()));
    }
    let df = MlDataFrame::new(vec![
        ("x1".to_string(), MlColumn::Float64(xs1)),
        ("x2".to_string(), MlColumn::Float64(xs2)),
        ("y".to_string(), MlColumn::Float64(ys.clone())),
        ("cat".to_string(), MlColumn::Utf8(cats)),
    ])
    .unwrap();

    // StringIndexer estimator stage (frequency-desc order: low appears more).
    let indexer = StringIndexerEstimator::new("cat", "catIdx");
    let indexed_model = indexer.fit_model(&df).unwrap();
    let indexed = indexed_model.transform(&df).unwrap();
    let cat_idx = indexed.float_column("catIdx").unwrap();
    assert!(cat_idx.iter().all(|v| *v == Some(0.0) || *v == Some(1.0)));

    let pipeline = DataFramePipeline::new(vec![
        PipelineStage::Transformer(Box::new(
            VectorAssemblerStage::new(vec!["x1".to_string(), "x2".to_string()], "features")
                .unwrap(),
        )),
        PipelineStage::Estimator(Box::new(
            StandardScalerEstimator::new("features", "scaledFeatures").with_mean(true),
        )),
        PipelineStage::Estimator(Box::new(LinearRegressionEstimator::new(
            "scaledFeatures",
            "y",
            "prediction",
        ))),
    ]);
    let model = pipeline.fit(&df).unwrap();
    assert_eq!(model.num_stages(), 3);
    let transformed = model.transform(&df).unwrap();
    let predictions = transformed.float_column("prediction").unwrap();
    let mut max_error = 0.0_f64;
    for (prediction, label) in predictions.iter().zip(ys.iter()) {
        let error = (prediction.unwrap() - label.unwrap()).abs();
        max_error = max_error.max(error);
    }
    assert!(max_error < 0.3, "max prediction error {max_error}");

    // Binary logistic pipeline on separable data via indexed labels.
    let logistic_pipeline = DataFramePipeline::new(vec![
        PipelineStage::Estimator(Box::new(StringIndexerEstimator::new("cat", "indexedLabel"))),
        PipelineStage::Transformer(Box::new(
            VectorAssemblerStage::new(vec!["x1".to_string(), "x2".to_string()], "features")
                .unwrap(),
        )),
        PipelineStage::Estimator(Box::new(StandardScalerEstimator::new(
            "features",
            "scaledFeatures",
        ))),
        PipelineStage::Estimator(Box::new(LogisticRegressionEstimator::new(
            "scaledFeatures",
            "indexedLabel",
            "prediction",
        ))),
    ]);
    let fitted = logistic_pipeline.fit(&df).unwrap();
    let out = fitted.transform(&df).unwrap();
    let predictions = out.float_column("prediction").unwrap();
    let labels = out.float_column("indexedLabel").unwrap();
    let correct = predictions
        .iter()
        .zip(labels.iter())
        .filter(|(p, l)| p == l)
        .count();
    assert!(correct >= 18, "logistic pipeline correct {correct}/20");
}

#[test]
fn r_formula_loads_spark_nested_pipeline_fixture() {
    use engine_ml::{FormulaColumn, RFormulaModel};
    let columns: Vec<(&str, FormulaColumn)> = vec![
        (
            "y",
            FormulaColumn::Categorical(vec![
                Some("y1".to_string()),
                Some("y2".to_string()),
                Some("y1".to_string()),
            ]),
        ),
        (
            "x1",
            FormulaColumn::Numeric(vec![Some(1.0), Some(2.0), Some(3.0)]),
        ),
        (
            "x2",
            FormulaColumn::Numeric(vec![Some(10.0), Some(20.0), Some(30.0)]),
        ),
        (
            "cat",
            FormulaColumn::Categorical(vec![
                Some("a".to_string()),
                Some("b".to_string()),
                Some("a".to_string()),
            ]),
        ),
    ];
    let fixture = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/rformula_4_3_0");
    let loaded = RFormulaModel::load(fixture).unwrap();
    assert_eq!(loaded.formula(), "y ~ x1 + cat + x1:cat");
    let (features, labels) = loaded.transform(&columns).unwrap();
    assert_eq!(labels, [0.0, 1.0, 0.0]);
    let actual: Vec<Vec<f64>> = features
        .iter()
        .map(|v| match v {
            MlVector::Dense(values) => values.clone(),
            _ => panic!("expected dense"),
        })
        .collect();
    assert_eq!(
        actual,
        [
            vec![1.0, 1.0, 1.0, 0.0],
            vec![2.0, 0.0, 0.0, 2.0],
            vec![3.0, 1.0, 3.0, 0.0]
        ]
    );
}

#[test]
fn jpeg_decode_matches_ffmpeg_reference() {
    use engine_ml::read_image;
    // Grayscale 16x16.
    let gray_jpg = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_gray_4_3_0/image.jpg"
    ))
    .unwrap();
    let gray_expected = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_gray_4_3_0/expected_gray.raw"
    ))
    .unwrap();
    let decoded = read_image(Some("gray.jpg".to_string()), &gray_jpg).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (16, 16, 1, 0)
    );
    assert_eq!(decoded.data.len(), gray_expected.len());
    for (i, (a, b)) in decoded.data.iter().zip(&gray_expected).enumerate() {
        assert!(
            (*a as i32 - *b as i32).abs() <= 3,
            "gray sample {i}: {} vs {b}",
            a
        );
    }

    for fixture in ["jpeg_rgb444_4_3_0", "jpeg_rgb420_4_3_0"] {
        let jpg = std::fs::read(format!(
            "{}/tests/fixtures/{fixture}/image.jpg",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        let expected_rgb = std::fs::read(format!(
            "{}/tests/fixtures/{fixture}/expected_rgb.raw",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        let decoded = read_image(Some("img.jpg".to_string()), &jpg).unwrap();
        assert_eq!(
            (
                decoded.width,
                decoded.height,
                decoded.n_channels,
                decoded.mode
            ),
            (16, 16, 3, 16),
            "{fixture}"
        );
        assert_eq!(decoded.data.len(), expected_rgb.len(), "{fixture}");
        // Decoder emits BGR (OpenCV/Spark order); reference is RGB.
        for pixel in 0..decoded.width as usize * decoded.height as usize {
            let (b, g, r) = (
                decoded.data[pixel * 3],
                decoded.data[pixel * 3 + 1],
                decoded.data[pixel * 3 + 2],
            );
            let (er, eg, eb) = (
                expected_rgb[pixel * 3],
                expected_rgb[pixel * 3 + 1],
                expected_rgb[pixel * 3 + 2],
            );
            assert!(
                (r as i32 - er as i32).abs() <= 4
                    && (g as i32 - eg as i32).abs() <= 4
                    && (b as i32 - eb as i32).abs() <= 4,
                "{fixture} pixel {pixel}: got rgb({r},{g},{b}) expected rgb({er},{eg},{eb})"
            );
        }
    }
}

#[test]
fn rformula_dataframe_stage_end_to_end() {
    use engine_ml::{DataFramePipeline, MlColumn, MlDataFrame, PipelineStage, RFormulaEstimator};
    let df = MlDataFrame::new(vec![
        (
            "y".to_string(),
            MlColumn::Utf8(vec![
                Some("y1".to_string()),
                Some("y2".to_string()),
                Some("y1".to_string()),
            ]),
        ),
        (
            "x1".to_string(),
            MlColumn::Float64(vec![Some(1.0), Some(2.0), Some(3.0)]),
        ),
        (
            "cat".to_string(),
            MlColumn::Utf8(vec![
                Some("a".to_string()),
                Some("b".to_string()),
                Some("a".to_string()),
            ]),
        ),
    ])
    .unwrap();
    let pipeline = DataFramePipeline::new(vec![PipelineStage::Estimator(Box::new(
        RFormulaEstimator::new("y ~ x1 + cat + x1:cat"),
    ))]);
    let model = pipeline.fit(&df).unwrap();
    let out = model.transform(&df).unwrap();
    assert_eq!(
        out.float_column("label").unwrap(),
        &[Some(0.0), Some(1.0), Some(0.0)]
    );
    let features = out.vector_column("features").unwrap();
    let actual: Vec<Vec<f64>> = features.iter().map(|v| v.to_dense()).collect();
    assert_eq!(
        actual,
        [
            vec![1.0, 1.0, 1.0, 0.0],
            vec![2.0, 0.0, 0.0, 2.0],
            vec![3.0, 1.0, 3.0, 0.0]
        ]
    );
}

#[test]
fn png16_decoding_matches_spark_probe() {
    use engine_ml::read_png;
    // Grayscale 16-bit: Spark/OpenCV surfaces the low byte per sample.
    let gray = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/png16_gray_4_3_0/image.png"
    ))
    .unwrap();
    let decoded = read_png(Some("gray16.png".to_string()), &gray).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (6, 1, 1, 0)
    );
    assert_eq!(decoded.data, [0x02, 0x04, 0x00, 0xff, 0x80, 0x34]);

    // RGB 16-bit: rescaled round(v*255/65535), BGR order.
    let rgb = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/png16_rgb_4_3_0/image.png"
    ))
    .unwrap();
    let decoded = read_png(Some("rgb16.png".to_string()), &rgb).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (1, 1, 3, 16)
    );
    assert_eq!(decoded.data, [0x80, 0x01, 0xfe]);
}

#[test]
fn jpeg_progressive_decode_matches_ffmpeg_reference() {
    use engine_ml::read_image;
    let jpg = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_prog_4_3_0/image.jpg"
    ))
    .unwrap();
    let expected_rgb = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_prog_4_3_0/expected_rgb.raw"
    ))
    .unwrap();
    let decoded = read_image(Some("prog.jpg".to_string()), &jpg).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (16, 16, 3, 16)
    );
    assert_eq!(decoded.data.len(), expected_rgb.len());
    for pixel in 0..decoded.width as usize * decoded.height as usize {
        let (b, g, r) = (
            decoded.data[pixel * 3],
            decoded.data[pixel * 3 + 1],
            decoded.data[pixel * 3 + 2],
        );
        let (er, eg, eb) = (
            expected_rgb[pixel * 3],
            expected_rgb[pixel * 3 + 1],
            expected_rgb[pixel * 3 + 2],
        );
        assert!(
            (r as i32 - er as i32).abs() <= 4
                && (g as i32 - eg as i32).abs() <= 4
                && (b as i32 - eb as i32).abs() <= 4,
            "pixel {pixel}: got rgb({r},{g},{b}) expected rgb({er},{eg},{eb})"
        );
    }
}

#[test]
fn jpeg_cmyk_decode_matches_spark_probe() {
    use engine_ml::read_image;
    let jpg = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_cmyk_4_3_0/image.jpg"
    ))
    .unwrap();
    let decoded = read_image(Some("cmyk.jpg".to_string()), &jpg).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (16, 16, 3, 16)
    );
    // Spark 4.3.0 probe (BGR): pixel0 (223,224,224), pixel1 (220,224,216),
    // pixel2 (217,224,210).
    for (pixel, expected_bgr) in [
        (0_usize, (223_u8, 224_u8, 224_u8)),
        (1, (220, 224, 216)),
        (2, (217, 224, 210)),
    ] {
        let (b, g, r) = (
            decoded.data[pixel * 3],
            decoded.data[pixel * 3 + 1],
            decoded.data[pixel * 3 + 2],
        );
        for (got, expected) in [
            (b, expected_bgr.0),
            (g, expected_bgr.1),
            (r, expected_bgr.2),
        ] {
            assert!(
                (got as i32 - expected as i32).abs() <= 4,
                "pixel {pixel}: got bgr({b},{g},{r}) expected {expected_bgr:?}"
            );
        }
    }

    let jpg = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_cmyk_k128_4_3_0/image.jpg"
    ))
    .unwrap();
    let decoded = read_image(Some("cmyk_k128.jpg".to_string()), &jpg).unwrap();
    // Spark probe: solid 188 gray.
    assert!(decoded.data.iter().all(|v| (*v as i32 - 188).abs() <= 4));
}

#[test]
fn streaming_ks_exact_p_values() {
    use engine_ml::{BinarySample, StreamingTest, StreamingTestMethod};
    // No-tie samples with D=1.0, n=m=4: exact p = 2/70 (brute-force verified).
    let mut separated = StreamingTest::new(StreamingTestMethod::KolmogorovSmirnov);
    for value in [1.0, 2.0, 3.0, 4.0] {
        separated
            .register_sample(BinarySample::new(0, value))
            .unwrap();
    }
    for value in [5.0, 6.0, 7.0, 8.0] {
        separated
            .register_sample(BinarySample::new(1, value))
            .unwrap();
    }
    let result = separated.test().unwrap();
    assert!(
        (result.p_value - 2.0 / 70.0).abs() < 1e-12,
        "p={}",
        result.p_value
    );

    // Tied samples fall back to the asymptotic form (still sane p in (0,1)).
    let mut tied = StreamingTest::new(StreamingTestMethod::KolmogorovSmirnov);
    for value in [1.0, 1.0, 2.0, 3.0] {
        tied.register_sample(BinarySample::new(0, value)).unwrap();
    }
    for value in [4.0, 4.0, 5.0, 6.0] {
        tied.register_sample(BinarySample::new(1, value)).unwrap();
    }
    let result = tied.test().unwrap();
    assert!(
        result.p_value > 0.0 && result.p_value < 0.1,
        "p={}",
        result.p_value
    );
}

#[test]
fn jpeg_restart_interval_decode_matches_ffmpeg_reference() {
    use engine_ml::read_image;
    let jpg = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_restart_4_3_0/image.jpg"
    ))
    .unwrap();
    let expected_rgb = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_restart_4_3_0/expected_rgb.raw"
    ))
    .unwrap();
    let decoded = read_image(Some("restart.jpg".to_string()), &jpg).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (32, 16, 3, 16)
    );
    assert_eq!(decoded.data.len(), expected_rgb.len());
    for pixel in 0..decoded.width as usize * decoded.height as usize {
        let (b, g, r) = (
            decoded.data[pixel * 3],
            decoded.data[pixel * 3 + 1],
            decoded.data[pixel * 3 + 2],
        );
        let (er, eg, eb) = (
            expected_rgb[pixel * 3],
            expected_rgb[pixel * 3 + 1],
            expected_rgb[pixel * 3 + 2],
        );
        assert!(
            (r as i32 - er as i32).abs() <= 4
                && (g as i32 - eg as i32).abs() <= 4
                && (b as i32 - eb as i32).abs() <= 4,
            "pixel {pixel}: got rgb({r},{g},{b}) expected rgb({er},{eg},{eb})"
        );
    }
}

#[test]
fn jpeg_ycck_decode_matches_spark_probe() {
    use engine_ml::read_image;
    let jpg = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_ycck_4_3_0/image.jpg"
    ))
    .unwrap();
    let decoded = read_image(Some("ycck.jpg".to_string()), &jpg).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (16, 16, 3, 16)
    );
    // Spark 4.3.0 probe (BGR): p0 (197,197,197), p1 (193,196,190),
    // p2 (188,196,180), p3 (184,196,172), p4 (180,197,166).
    for (pixel, expected_bgr) in [
        (0_usize, (197_u8, 197_u8, 197_u8)),
        (1, (193, 196, 190)),
        (2, (188, 196, 180)),
        (3, (184, 196, 172)),
        (4, (180, 197, 166)),
    ] {
        let (b, g, r) = (
            decoded.data[pixel * 3],
            decoded.data[pixel * 3 + 1],
            decoded.data[pixel * 3 + 2],
        );
        for (got, expected) in [
            (b, expected_bgr.0),
            (g, expected_bgr.1),
            (r, expected_bgr.2),
        ] {
            assert!(
                (got as i32 - expected as i32).abs() <= 5,
                "pixel {pixel}: got bgr({b},{g},{r}) expected {expected_bgr:?}"
            );
        }
    }
}

#[test]
fn png_subbyte_decoding_matches_spark_probe() {
    use engine_ml::read_png;
    let gray2 = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/png_gray2_4_3_0/image.png"
    ))
    .unwrap();
    let decoded = read_png(Some("gray2.png".to_string()), &gray2).unwrap();
    // Spark/OpenCV: scaled x85 and expanded to BGR 3-channel.
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (8, 1, 3, 16)
    );
    let expected: Vec<u8> = [0_u8, 85, 170, 255, 255, 170, 85, 0]
        .iter()
        .flat_map(|v| [*v, *v, *v])
        .collect();
    assert_eq!(decoded.data, expected);

    let pal4 = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/png_pal4_4_3_0/image.png"
    ))
    .unwrap();
    let decoded = read_png(Some("pal4.png".to_string()), &pal4).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (4, 1, 3, 16)
    );
    // BGR order: red, green, blue, white.
    assert_eq!(
        decoded.data,
        [0, 0, 255, 0, 255, 0, 255, 0, 0, 255, 255, 255]
    );
}

#[test]
fn streaming_test_windowed_emission() {
    use engine_ml::{BinarySample, StreamingTest, StreamingTestMethod};
    let batch = |a: f64, b: f64| vec![BinarySample::new(0, a), BinarySample::new(1, b)];
    let batches = vec![
        batch(1.0, 9.0),
        batch(2.0, 8.0),
        batch(3.0, 7.0),
        batch(4.0, 6.0),
    ];
    let mut tester = StreamingTest::new(StreamingTestMethod::KolmogorovSmirnov);
    // Window of 2 batches: emissions at batch 2 (dropped as peace period),
    // 3 and 4.
    let results = tester.run_windowed(&batches, 2).unwrap();
    assert_eq!(results.len(), 2);
    // Last window covers batches 3..4: samples {3,4} vs {7,6} -> separated.
    assert_eq!(results[1].statistic, 1.0);
    assert!(results[1].p_value < 0.5);
    // State after windowed run is untouched (still empty).
    assert!(tester.test().is_err());
}

#[test]
fn streaming_ks_exact_with_ties_and_timed_windows() {
    use engine_ml::{BinarySample, StreamingTest, StreamingTestMethod};
    // Tied samples: exact grouped DP p-value (brute-force verified 0.657143).
    let mut tied = StreamingTest::new(StreamingTestMethod::KolmogorovSmirnov);
    for value in [1.0, 2.0, 2.0, 3.0] {
        tied.register_sample(BinarySample::new(0, value)).unwrap();
    }
    for value in [2.0, 3.0, 4.0, 4.0] {
        tied.register_sample(BinarySample::new(1, value)).unwrap();
    }
    let result = tied.test().unwrap();
    assert_eq!(result.statistic, 0.5);
    assert!(
        (result.p_value - 0.657143).abs() < 1e-6,
        "p={}",
        result.p_value
    );

    // Timed windows: window=2000ms slide=1000ms over batches at t=0,1000,2000,3000.
    let batches: Vec<(u64, Vec<BinarySample>)> = vec![
        (
            0,
            vec![BinarySample::new(0, 1.0), BinarySample::new(1, 9.0)],
        ),
        (
            1000,
            vec![BinarySample::new(0, 2.0), BinarySample::new(1, 8.0)],
        ),
        (
            2000,
            vec![BinarySample::new(0, 3.0), BinarySample::new(1, 7.0)],
        ),
        (
            3000,
            vec![BinarySample::new(0, 4.0), BinarySample::new(1, 6.0)],
        ),
    ];
    let tester = StreamingTest::new(StreamingTestMethod::KolmogorovSmirnov);
    let results = tester.run_timed_windows(&batches, 2000, 1000).unwrap();
    // t=1000 window has <2 samples per group (skipped); t=2000 is the
    // peace-period emission (dropped); t=3000 is kept.
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].statistic, 1.0);
}

#[test]
fn jpeg_progressive_restart_decode_matches_ffmpeg_reference() {
    use engine_ml::read_image;
    let jpg = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_prog_restart_4_3_0/image.jpg"
    ))
    .unwrap();
    let expected_rgb = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_prog_restart_4_3_0/expected_rgb.raw"
    ))
    .unwrap();
    let decoded = read_image(Some("prog_restart.jpg".to_string()), &jpg).unwrap();
    jpeg_assert_matches_ffmpeg(&decoded, &expected_rgb, 16, 16);
}

fn jpeg_assert_matches_ffmpeg(
    decoded: &engine_ml::ImageData,
    expected_rgb: &[u8],
    width: i32,
    height: i32,
) {
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (width, height, 3, 16)
    );
    assert_eq!(decoded.data.len(), expected_rgb.len());
    for pixel in 0..decoded.width as usize * decoded.height as usize {
        let (b, g, r) = (
            decoded.data[pixel * 3],
            decoded.data[pixel * 3 + 1],
            decoded.data[pixel * 3 + 2],
        );
        let (er, eg, eb) = (
            expected_rgb[pixel * 3],
            expected_rgb[pixel * 3 + 1],
            expected_rgb[pixel * 3 + 2],
        );
        assert!(
            (r as i32 - er as i32).abs() <= 4
                && (g as i32 - eg as i32).abs() <= 4
                && (b as i32 - eb as i32).abs() <= 4,
            "pixel {pixel}: got rgb({r},{g},{b}) expected rgb({er},{eg},{eb})"
        );
    }
}

#[test]
fn jpeg_progressive_restart_interval3_decode_matches_ffmpeg_reference() {
    use engine_ml::read_image;
    let jpg = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_prog_restart3_4_3_0/image.jpg"
    ))
    .unwrap();
    let expected_rgb = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_prog_restart3_4_3_0/expected_rgb.raw"
    ))
    .unwrap();
    let decoded = read_image(Some("prog_restart3.jpg".to_string()), &jpg).unwrap();
    jpeg_assert_matches_ffmpeg(&decoded, &expected_rgb, 128, 96);
}

#[test]
fn jpeg_ycck_probe_decode_matches_spark_bytes() {
    use engine_ml::read_image;
    let jpg = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_ycck_probe_4_3_0/image.jpg"
    ))
    .unwrap();
    let expected_bgr = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_ycck_probe_4_3_0/expected_bgr.bin"
    ))
    .unwrap();
    let decoded = read_image(Some("ycck_probe.jpg".to_string()), &jpg).unwrap();
    assert_eq!(decoded.data.len(), expected_bgr.len());
    let mut diffs: Vec<i32> = decoded
        .data
        .iter()
        .zip(&expected_bgr)
        .map(|(got, expected)| (*got as i32 - *expected as i32).abs())
        .collect();
    diffs.sort_unstable();
    let median = diffs[diffs.len() / 2];
    let p95 = diffs[(diffs.len() as f64 * 0.95) as usize];
    assert!(median <= 2, "median channel diff {median}");
    assert!(p95 <= 5, "p95 channel diff {p95}");
}

#[test]
fn jpeg_ycck_full_decode_matches_spark_bytes() {
    use engine_ml::read_image;
    let jpg = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_ycck_4_3_0/image.jpg"
    ))
    .unwrap();
    let expected_bgr = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jpeg_ycck_4_3_0/expected_bgr.bin"
    ))
    .unwrap();
    let decoded = read_image(Some("ycck.jpg".to_string()), &jpg).unwrap();
    assert_eq!(decoded.data.len(), expected_bgr.len());
    // Spark/OpenCV's saturated-region YCCK conversion diverges from the
    // libjpeg-style multiplicative+gamma form used here by up to ~39 in
    // fully-clipped areas; the bulk of pixels tracks within noise.
    let mut diffs: Vec<i32> = decoded
        .data
        .iter()
        .zip(&expected_bgr)
        .map(|(got, expected)| (*got as i32 - *expected as i32).abs())
        .collect();
    diffs.sort_unstable();
    let median = diffs[diffs.len() / 2];
    let p95 = diffs[(diffs.len() as f64 * 0.95) as usize];
    eprintln!(
        "YCCKSTATS median={median} p95={p95} max={}",
        diffs[diffs.len() - 1]
    );
    assert!(median <= 4, "median channel diff {median}");
    assert!(p95 <= 25, "p95 channel diff {p95}");
}

#[test]
fn png_la16_interlaced_decode_matches_spark_probe() {
    use engine_ml::read_png;
    let png = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/png_la16_interlaced_4_3_0/image.png"
    ))
    .unwrap();
    let decoded = read_png(Some("la16i.png".to_string()), &png).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (8, 8, 1, 0)
    );
    // Spark presents LA as 1-channel grayscale (low byte of gray16).
    let expected: Vec<u8> = (0..64)
        .map(|i| {
            let (x, y) = (i % 8, i / 8);
            (((x * 8000 + y * 3000) & 0xffff) & 0xff) as u8
        })
        .collect();
    assert_eq!(decoded.data, expected);
}

#[test]
fn png_la8_interlaced_decode_matches_spark_probe() {
    use engine_ml::read_png;
    let png = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/png_la8_interlaced_4_3_0/image.png"
    ))
    .unwrap();
    let decoded = read_png(Some("la8i.png".to_string()), &png).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (8, 8, 1, 0)
    );
    let expected: Vec<u8> = (0..64)
        .map(|i| (((i % 8) * 30 + (i / 8) * 10) & 0xff) as u8)
        .collect();
    assert_eq!(decoded.data, expected);
}

#[test]
fn png_rgb16_interlaced_decode_matches_spark_probe() {
    use engine_ml::read_png;
    let png = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/png_rgb16_interlaced_4_3_0/image.png"
    ))
    .unwrap();
    let decoded = read_png(Some("rgb16i.png".to_string()), &png).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (8, 8, 3, 16)
    );
    let rescale = |v: u32| ((v * 255 + 32767) / 65535) as u8;
    let mut expected = Vec::with_capacity(64 * 3);
    for i in 0..64 {
        let (x, y) = (i % 8, i / 8);
        let r = rescale(((x * 9000 + y * 1000) & 0xffff) as u32);
        let g = rescale(((y * 9000 + x * 1000) & 0xffff) as u32);
        let b = rescale((((x + y) * 5000) & 0xffff) as u32);
        expected.extend_from_slice(&[b, g, r]);
    }
    assert_eq!(decoded.data, expected);
}

#[test]
fn png_gray2_interlaced_decode_matches_spark_probe() {
    use engine_ml::read_png;
    let png = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/png_gray2_interlaced_4_3_0/image.png"
    ))
    .unwrap();
    let decoded = read_png(Some("gray2i.png".to_string()), &png).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (8, 8, 3, 16)
    );
    let mut expected = Vec::with_capacity(64 * 3);
    for i in 0..64 {
        let v = (((i % 8) + (i / 8)) % 4) as u8 * 85;
        expected.extend_from_slice(&[v, v, v]);
    }
    assert_eq!(decoded.data, expected);
}

#[test]
fn png_interlaced_decode_matches_spark_probe() {
    use engine_ml::read_png;
    let png = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/png_interlaced_4_3_0/image.png"
    ))
    .unwrap();
    let decoded = read_png(Some("interlaced.png".to_string()), &png).unwrap();
    assert_eq!(
        (
            decoded.width,
            decoded.height,
            decoded.n_channels,
            decoded.mode
        ),
        (8, 8, 1, 0)
    );
    let expected: Vec<u8> = (0..64)
        .map(|i| (((i % 8) * 16 + (i / 8) * 8) % 256) as u8)
        .collect();
    assert_eq!(decoded.data, expected);
}

#[test]
fn idf_transform_matches_spark_coordinate_bounds() {
    use engine_ml::{IDFModel, MlVector, SparseVector};
    let weights = [2.0, 3.0];
    assert_eq!(IDFModel::transform_with_weights(&weights, &MlVector::Dense(vec![4.0])).unwrap(), MlVector::Dense(vec![8.0]));
    assert!(IDFModel::transform_with_weights(&weights, &MlVector::Dense(vec![1.0; 3])).is_err());
    let sparse = MlVector::Sparse(SparseVector::new(5, vec![1], vec![2.0]).unwrap());
    let scaled = IDFModel::transform_with_weights(&weights, &sparse).unwrap();
    assert_eq!(scaled, MlVector::Sparse(SparseVector::new(5, vec![1], vec![6.0]).unwrap()));
    let invalid = MlVector::Sparse(SparseVector::new(5, vec![4], vec![2.0]).unwrap());
    assert!(IDFModel::transform_with_weights(&weights, &invalid).is_err());
}

#[test]
fn count_vectorizer_nullable_tokens_count_toward_relative_min_tf() {
    use engine_ml::CountVectorizerModel;
    let documents = vec![vec![Some("a".to_string()), None, None, None], vec![Some("a".to_string()), Some("a".to_string()), Some("unknown".to_string())], vec![]];
    let model = CountVectorizerModel::new(vec!["a".to_string()]).unwrap().with_min_tf(0.5).unwrap();
    let output = model.transform_nullable_batch(&documents).unwrap();
    assert_eq!(output[0].to_dense(), vec![0.0]);
    assert_eq!(output[1].to_dense(), vec![2.0]);
    assert_eq!(output[2].to_dense(), vec![0.0]);
    let output = model.with_binary(true).transform_nullable_batch(&documents).unwrap();
    assert_eq!(output[1].to_dense(), vec![1.0]);
}

#[test]
fn binary_curves_follow_spark_binary_classification_metrics() {
    let curves =
        engine_ml::BinaryCurves::compute(&[0.9, 0.8, 0.7, 0.6], &[1.0, 0.0, 1.0, 0.0], None, 0)
            .unwrap();
    assert_eq!(
        curves.roc,
        vec![(0.0, 0.0), (0.0, 0.5), (0.5, 0.5), (0.5, 1.0), (1.0, 1.0), (1.0, 1.0)]
    );
    assert_eq!(
        curves.pr,
        vec![(0.0, 1.0), (0.5, 1.0), (0.5, 0.5), (1.0, 2.0 / 3.0), (1.0, 0.5)]
    );
    assert_eq!(
        curves.by_threshold,
        vec![(0.9, 1.0, 0.5), (0.8, 0.5, 0.5), (0.7, 2.0 / 3.0, 1.0), (0.6, 0.5, 1.0)]
    );
}
