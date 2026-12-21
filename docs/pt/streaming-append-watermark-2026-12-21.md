# Streaming append com watermark — 2026-12-21

O motor Rust agora finaliza um subconjunto de agregações `append` por watermark. Ele mantém as linhas dos grupos abertos, agrega somente os grupos finalizados e remove essas linhas do estado. A implementação anterior emitia resultados parciais de cada trigger; esses parciais não correspondiam ao contrato do Spark.

## Escopo implementado

- Plano `Aggregate(WithWatermark(Read streaming))` com `groupBy` simples que inclui a coluna original de evento e, opcionalmente, outras colunas simples.
- Sink `memory`, usando watermark monotônico, filtragem de eventos atrasados pelo watermark anterior e finalização inclusiva (`evento <= watermark`).
- Microbatch sem novas entradas após avanço do watermark, inclusive em `AvailableNow`, para emitir os grupos elegíveis.
- Checkpoint local guarda somente linhas de grupos ainda abertos; retomar a mesma consulta restaura essas linhas e os arquivos já processados.

Planos sem watermark, agrupamentos que não incluem a coluna de evento, janelas, transformações intermediárias, pós-agregações e sinks diferentes de `memory` são rejeitados com erro explícito. Isso evita apresentar resultados parciais como agregados finais.

## Validação

A referência Spark 4.3.0 foi executada em Docker, sem uso de JVM no motor Rust. Para watermark de 1 segundo, o teste agrupou diretamente o timestamp de evento e comparou os seguintes snapshots, sem depender da ordem das linhas:

| Entradas novas (segundos) | Resultado acumulado no memory sink |
| --- | --- |
| 0, 0, 3 | (0, 2) |
| 3, 6 | (0, 2), (3, 2) |
| 0, 9 | (0, 2), (3, 2), (6, 1) |

O evento 0 do último trigger é atrasado e descartado. O grupo 9 continua aberto e não aparece no sink. O teste nativo retoma a consulta entre os triggers pelo checkpoint local e repete uma retomada sem arquivo novo para conferir ausência de duplicação. O sink de memória permanece na mesma sessão durante essas retomadas.

`cargo check -p engine-connect --offline --locked` passou. A suíte `streaming::checkpoint_tests` passou **12/12**, sem falhas ou testes ignorados.

Testes adicionais verificam rejeição de planos sem chave finalizável e o limite exato do watermark com timestamps de nanossegundos e valores nulos. As evidências ficam em `target/project_audit/2026-12-21-stream-append/`.

## Limites restantes

O estado retém linhas de entrada, sem agregação incremental nem limite de memória; um grupo aberto grande continua consumindo memória. Valores nulos de evento não são finalizados. Não foi validada recuperação do servidor inteiro ou durabilidade do sink `memory` entre processos. Janelas fixas, deslizantes e de sessão, outros sinks e propagação geral de metadata do watermark continuam pendentes.

A referência antiga de janelas de 18/12 criava arquivos com horários de modificação empatados. O Spark ingeriu alguns fora da ordem temporal e descartou um evento por atraso. Ao fixar horários de modificação distintos, a referência emitiu [0,2), [2,4) e [6,8) para entradas 0,3,6,9. Essa correção do fixture esclarece a observação anterior; não comprova implementação nativa de janelas.
