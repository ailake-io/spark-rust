# SaveAsTextFile com GzipCodec no RDD Rust

`Rdd::save_as_text_file_gzip(path)` grava um fluxo gzip por partição local,
incluindo partições vazias. Os nomes são `part-00000.gz` e seguintes.
O marcador `_SUCCESS` é criado após concluir a escrita de todas as partições.
O mesmo destino não pode ser usado duas vezes.

O Spark 4.3.0 em Docker, com `org.apache.hadoop.io.compress.GzipCodec`, gerou
quatro arquivos para duas linhas em quatro partições. O teste Rust reproduz
os nomes e lê o conteúdo descomprimido, incluindo Unicode, newline e as duas
partições vazias. A comparação é de conteúdo e layout dos arquivos.

A implementação funciona no filesystem local, com tipos Rust que implementam
`Display`. Outros codecs e execução distribuída ficam em aberto.
O oráculo está em `crates/engine-rdd/tests/reference/RddGzipReference.py`.

A suíte completa do RDD passou 241 testes.
