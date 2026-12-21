# Fonte streaming de tabela por snapshot — 2026-12-21

A fonte `TableSnapshot` deixou de selecionar o final da tabela usando somente a contagem de linhas. Esse comportamento podia ignorar alterações ou exclusões e emitir linhas erradas quando o resultado era reordenado.

Agora o motor compara o snapshot atual com o anterior por linhas tipadas e suas multiplicidades. Uma reordenação não produz dados novos. Se a quantidade de uma linha aumenta, somente as ocorrências adicionais são emitidas. Se alguma linha anterior desaparece, a consulta falha antes de emitir o resultado do trigger, indicando que a fonte deixou de ser append-only. Mudanças no esquema também são recusadas.

## Checkpoint

O checkpoint local inclui o snapshot anterior em Arrow IPC. Na retomada em outra sessão, esse snapshot permite identificar linhas novas mesmo quando a tabela está em outra ordem. O limite existente de 512 MiB para o arquivo de checkpoint continua valendo.

Checkpoints antigos de tabela que contêm apenas `emitted > 0`, sem o snapshot, são recusados com mensagem explícita: não existe informação suficiente para provar a identidade das linhas já consumidas. Para voltar a processar essa fonte, é preciso usar um novo `checkpointLocation` e reconciliar o sink existente. Checkpoints de arquivos/rate/CDC continuam usando os seus formatos anteriores.

## Testes

Quatro testes focais passaram:

- Reordenação, inserção de duplicatas e rejeição de alteração/exclusão, tabela esvaziada e mudança de esquema.
- Identidade com colunas tipadas, NULL, separadores em strings, NaNs de representações diferentes e zeros de sinais diferentes.
- Recusa de checkpoint legado não vazio sem snapshot; aceitação do offset legado zero.
- Coleta real por `NamedTable`, checkpoint, retomada em nova sessão com reordenação e inserção; trigger ocioso sem duplicação e erro de mutação sem avançar o offset.

`cargo check -p engine-connect --offline --locked` passou; a suíte completa `streaming::checkpoint_tests` passou **16/16**, sem falhas ou testes ignorados. Logs e resumo ficam em `target/project_audit/2026-12-21-stream-table/`.

## Limites

A fonte continua baseada em varredura completa de snapshot. O motor retém o snapshot anterior e calcula uma tabela de multiplicidades; custo e estado crescem com a tabela. Ainda não há offsets de log transacional por versão, execução incremental distribuída nem aplicação de updates/deletes. Uma alteração que preserve exatamente o mesmo multiconjunto de linhas é indistinguível de reordenação.

Os testes validam o contrato local append-only; não certificam equivalência com fontes transacionais de Spark/Delta/Iceberg nem recuperação de cluster após queda. A retomada em nova sessão verifica estado da fonte; não torna um sink memory durável entre processos.
