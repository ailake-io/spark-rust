# Persistência `DISK_ONLY` no RDD nativo

Data: 2026-12-24. A API `Rdd::persist_disk()` adiciona persistência local em arquivos ao `engine-rdd`. A chamada não materializa os dados; cada partição é serializada com bincode quando a primeira ação a solicita, e as ações seguintes leem o arquivo da partição.

O cache em disco é compartilhado pelos aliases do mesmo RDD. `unpersist()` remove o diretório de cache e as ações seguintes reexecutam a lineage. Os arquivos temporários são publicados por rename atômico. Os tipos precisam implementar `Serialize + DeserializeOwned`; `cache()` e `persist()` existentes continuam usando memória sem adicionar bounds.

O oracle Docker Spark 4.3.0 confirmou que `StorageLevel.DISK_ONLY` informa `useDisk=true`, `useMemory=false`, `useOffHeap=false`, `deserialized=false` e replicação 1 antes e depois de `collect`; após `unpersist`, o nível volta a `None`. A API Rust é uma extensão local (`persist_disk`) e não representa opções de replicação, off-heap, block manager distribuído ou todos os flags de `StorageLevel`. Não existe spill `MEMORY_AND_DISK` neste patch.

## Validação

- Focais de memória e disco (`native_rdd_cache`, `native_rdd_get_storage_level`, `native_rdd_persist_disk`): 5 passaram.
- `cargo test --offline -j 2 -p engine-rdd --lib`: 31 passaram.
- `cargo fmt -p engine-rdd -- --check` e `git diff --check`: passaram.
- Referência Spark 4.3.0: `crates/engine-rdd/tests/reference/RddStorageLevelReference.py`; saída filtrada em `target/project_audit/2026-12-24-rdd-native-parity/storage-level-spark.log`.
