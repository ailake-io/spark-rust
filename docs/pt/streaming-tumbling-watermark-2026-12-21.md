# Janelas fixas em streaming append — 2026-12-21

O motor Rust agora aceita uma janela fixa (`window(ts, duration)`, tumbling) em `Aggregate(WithWatermark(Read streaming))` com sink memory. A janela começa em múltiplos da duração a partir da época Unix, preserva o alias da coluna e produz um struct `start/end` de timestamps em microssegundos.

São aceitas durações inteiras positivas em microsegundos, milissegundos, segundos, minutos, horas e dias. O slide pode ser omitido ou igual à duração. Offsets, durações fracionárias, janelas deslizantes/de sessão, múltiplas janelas, combinação de janela e timestamp bruto, operadores intermediários/pós-agregação e outros sinks continuam recusados explicitamente.

## Contrato validado

A finalização e o descarte por atraso usam **o fim da janela**, inclusive no limite de igualdade com o watermark. Isso permite que um evento anterior ao watermark atual atualize uma janela ainda aberta. Eventos NULL não formam janela. A divisão em períodos usa piso, inclusive para timestamps negativos.

Referência Spark 4.3.0 executada em Docker com watermark de 1 segundo e janela de 2 segundos:

| Eventos novos (segundos) | Resultado acumulado (início, fim, count) |
| --- | --- |
| 0, 1, 3, NULL | (0,2,2) |
| 2, 6 | (0,2,2), (2,4,2) |
| 1, 9 | (0,2,2), (2,4,2), (6,8,1) |

Os snapshots Rust coincidiram com Spark nos três triggers. O teste nativo retoma a consulta pelo checkpoint entre triggers e repete uma retomada sem arquivo novo, sem duplicação. Também verifica alias `bucket`, precisão de microssegundos, descarte de NULL, igualdade no fim da janela e timestamp negativo de -1ns. O cliente Connect foi inspecionado serializando a expressão `window` sem servidor.

`cargo check -p engine-connect --offline --locked` passou; testes focais de janela 2/2 e suíte `streaming::checkpoint_tests` 19/19, sem falhas/ignorados. Evidências em `target/project_audit/2026-12-21-stream-windows/`.

## Limites

A implementação guarda as linhas dos grupos abertos, sem estado agregado incremental ou limite de memória por janela. A recuperação validada é de consulta/checkpoint na mesma sessão; não certifica queda do servidor, cluster HA ou durabilidade de sink memory. Igualdade universal de metadata, nullability, TIMESTAMP/TIMESTAMP_NTZ e timezone não foi certificada; a referência capturou o schema Spark para comparação futura. As demais janelas e combinações de planos continuam gaps.
