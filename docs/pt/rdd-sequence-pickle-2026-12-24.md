# RDD SequenceFile e pickle — validação Spark 4.3.0

Data: 2026-12-24. Oráculo: `apache/spark:4.3.0`, Python 3.10.12, `local[2]`, Docker sem rede, 1 CPU e 2 GiB.

## Resultado

`saveAsSequenceFile` escreve SequenceFile V6 sem compressão para os tipos Writable suportados e para o sistema de arquivos local. O Spark 4.3 leu de volta os registros Rust `(1, "a"), (2, "é"), (3, "c")` e também abriu arquivos tipados vazios. O cabeçalho foi corrigido para gravar o número de entradas de metadata como inteiro de 32 bits, conforme o formato Hadoop.

`saveAsPickleFile` grava lotes pickle em SequenceFile com `NullWritable` e `BytesWritable`. Spark leu de volta os valores Rust `[10, 20, 30, 40]` e a saída vazia. A validação cruzada encontrou e corrigiu o descritor Java externo: arrays de arrays de bytes devem usar `[[B`; o helper genérico da dependência produzia `[L[B;`.

Os quatro testes focados passaram, assim como `cargo test --offline -p engine-rdd`. Diferenças registradas: PySpark rejeita `saveAsSequenceFile` em RDD vazio, enquanto o Rust conhece os tipos estáticos e grava partições vazias; Rust não expõe o argumento opcional de codec; não há implementação de Hadoop FileSystem; pickle cobre os valores Serde suportados, não classes Python arbitrárias ou bytes idênticos ao protocolo mais alto do CPython.

## Evidência

- Teste Rust: `crates/engine-rdd/tests/native_rdd_sequence_pickle_compat.rs` (4/4).
- Oráculo e leitor cruzado: `crates/engine-rdd/tests/reference/RddSequencePickleReference.py`.
- Arquivos temporários do diferencial: `target/project_audit/2026-12-24-rdd-seq-pickle/`.
