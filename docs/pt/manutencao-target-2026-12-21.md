# Limpeza controlada do target — 2026-12-21

O target estava em319,30GiB (342,84GB decimais), acima do teto autorizado de150GB. Foram removidos **233 executáveis antigos de testes** de `target/debug/deps`, reduzindo o target para **130,19GiB /139,79GB**. O filesystem passou de91% para70% de uso.

A seleção exigiu nome de teste `native_*`/`engine_*`, formato ELF, permissão de execução, tamanho acima de10MB e idade superior a1hora. Antes de cada remoção foi conferido que o executável não estava em uso e que não havia cargo/rustc/linker ativo neste projeto. A limpeza pararia se uma compilação começasse.

Permaneceram os binários das aplicações master/worker/connect/sql, dependências rlib/rmeta, arquivos de build/incremental/fingerprints, código, fixtures, dados e evidências de auditoria. Nenhum processo foi encerrado. Os testes cujos executáveis foram removidos podem precisar de relink na próxima execução; isso é reconstruível pelo Cargo.

O manifesto completo com nomes, tamanhos e datas está em `target/project_audit/2026-12-21-broadcast-lifecycle/cleanup-manifest.json`. A tarefa seguinte usa somente Python/Docker e não dispara build Rust. O arquivo `crates/engine-connect/src/streaming.rs` permanece sob trabalho do Claude e não fez parte desta alteração.
