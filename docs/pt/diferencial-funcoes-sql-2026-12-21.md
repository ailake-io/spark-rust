# Diferencial automático de funções SQL — 2026-12-21

Método: `SHOW FUNCTIONS` no Spark 4.3.0 (591 funções) e todos os exemplos de `DESCRIBE FUNCTION EXTENDED` (1.340), executados via Connect no Spark e no spark-rust, sessão `America/Los_Angeles`. 47 exemplos não determinísticos pulados.

| Resultado | Exemplos |
| --- | ---: |
| Idênticos | 1.126 |
| Spark falha, spark-rust responde (TIME/Avro desligados na referência) | 54 |
| Diferença de valor | 56 |
| Só spark-rust falha | 50 |
| Ambos falham, classe diferente | 7 |

## Falhas reais

1. **`SET` em SQL quebrado**: `SET spark.x=v` dá "Could not find config namespace spark"; `SET`, `SET chave` e `RESET` dão erro de parse. (`spark.conf.set` funciona.) Derruba 25 exemplos.
2. **Timestamps nanos** (`spark.sql.timestampNanosTypes.enabled`, `timestamp_nanos`, `unix_nanos`, `now(9)`): depende de SET; classe de erro difere.
3. **`spark.sql.parser.escapedStringLiterals`**: não suportado; `like`/`ilike`/`rlike`/`regexp`/`regexp_like` com escape falham.
4. **Arrays de intervalo para o cliente** (`percentile`, `approx_percentile`, `percentile_approx` sobre interval): UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION.
5. **`regr_count`** devolve UInt64 (não convertível); deve ser BIGINT.
6. **`map_zip_with`**: tipo do resultado não bate com o schema.
7. **`session_window`** em SQL não funciona.
8. **`window()` em SQL com string de timestamp**: interpretada em UTC, não no fuso da sessão (janelas deslocadas). Mesmo efeito em `window_time`.
9. **Codificação binária de Variant**: metadata com cabeçalho diferente (`0x11` vs `0x01`) e inteiros pequenos como int32 em vez de int8. Valores lógicos iguais, bytes diferentes. ~35 exemplos (`parse_json`, `variant_*`, `to_variant_object`).
10. **`variant_strip_nulls(parse_json('null'))`**: devolve NULL SQL; Spark devolve variant null.
11. **`mode(col, false)`** com empate: escolhe -10; Spark escolhe 0.
12. **`try_avg` de intervalo, `localtime(p)`, `from_avro` sem schema**: classe de erro diferente.

## Diferenças aceitáveis

- `aes_encrypt` (IV aleatório), `unix_timestamp()` (relógio), `grouping`/`grouping_id` sem ORDER BY, `approx_top_k` com empate.
- Último dígito de float: `kurtosis`, `skewness`, `regr_sxx`, `regr_syy`.

## Fora deste diferencial

Wrappers PySpark (`pyspark.sql.functions`, 568), API DataFrame, instruções SQL não-função (DDL/DML/catálogo) e opções de reader/writer não são cobertos pelos exemplos. Itens de streaming, RDD, ML, GraphX, K8s e certificação seguem em `revisao-paridade-2026-12-21.md`.
