# Streaming update: grupos tocados — 2026-12-21

A comparação com Spark 4.3.0 confirmou uma divergência no filtro anterior de `update`: ele emitia somente linhas cujo resultado completo diferia do trigger anterior. O Spark emite grupos que receberam novas entradas, inclusive quando o agregado mantém o valor.

Exemplo validado com `groupBy(key).sum(value)` e sink memory:

| Entradas novas | Linhas acumuladas no sink |
| --- | --- |
| a=5, b=7 | (a,5), (b,7) |
| a=0 | (a,5), (a,5), (b,7) |
| b=-7, b=7 | (a,5), (a,5), (b,7), (b,7) |

O motor identifica as chaves dos grupos tocados nas entradas do trigger, recalcula a agregação sobre o histórico e emite somente esses grupos. A comparação de chaves usa valores tipados e igualdade de set operations, sem strings de depuração. Grupos sem chave usam a linha do agregado global.

O escopo continua restrito ao sink memory e a um Aggregate GROUPBY direto, sem watermark/deduplicação, agregação aninhada ou operadores posteriores. A implementação retém todas as entradas e recalcula resultados; estado incremental, janelas e durabilidade geral do sink continuam pendentes.

`cargo check -p engine-connect --offline --locked` passou e a suíte `streaming::checkpoint_tests` passou **17/17**, sem falhas ou ignorados. A referência Spark clássico rodou em Docker. O teste nativo repete os três triggers com checkpoint local entre as consultas e compara a multiplicidade de cada linha emitida; não é uma certificação de recuperação do servidor inteiro. Evidências em `target/project_audit/2026-12-21-stream-update-touched/`.
