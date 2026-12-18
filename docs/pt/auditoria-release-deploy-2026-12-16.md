# Auditoria release, instalação e implantação — 16/12/2026

Status atual: falhas de implantação corrigidas e retestadas. Histórico da auditoria inicial preservado abaixo.

## Correções e reteste — estado atual

As alterações estão no working tree, sobre o commit `eaf3e292`;
nenhuma implementação Rust foi alterada. As falhas descritas na seção histórica
abaixo representam o estado anterior às correções.

| Item | Correção e comprovação | Estado atual |
|---|---|---|
| K1 — variável de Service | `enableServiceLinks: false` nos três workloads. Manifesto aplicado diretamente em Kind novo; variável conflitante ausente no master. | **CORRIGIDO** |
| K2 — registro/DNS dos workers | Service headless com `publishNotReadyAddresses: true`; workers anunciam `status.podIP` pelo Downward API, evitando depender da publicação DNS para callbacks; initContainer com o Python da própria imagem aguarda o scheduler. | **CORRIGIDO**; namespace final novo com quatro pods Ready e zero reinícios, incluindo initContainers. |
| D1 — exemplo remoto com token | Docs PT/EN configuram certificado/chave no servidor, CA no cliente, SAN compatível e `use_ssl=true`. Consulta PySpark 4.3 passou com TLS real entre containers distintos via DNS. | **CORRIGIDO**; CA não confiável e hostname incorreto recusados; token ausente/inválido retorna UNAUTHENTICATED. |
| E1 — pools Docker esgotados | Novo `deploy/docker/compose-subnet.yaml` opcional exige `SPARK_RUST_SUBNET` com CIDR livre escolhido pelo operador. Testado com `10.250.16.0/24` após verificar rotas/redes. | **CONTORNO ENTREGUE E TESTADO**; não altera pools globais nem fixa subnet padrão. |
| O1 — logs remotos sem TLS | Proteção de acesso preservada. TLS do endpoint Connect testado nesta rodada não é o mTLS das portas internas/logs. | **COMPORTAMENTO ESPERADO**, sem remoção da proteção. |
| B1 — warnings release | Build continua emitindo avisos existentes; não bloqueiam compilação. | **PERMANECEM**, sem alteração de código Rust. |

Resultados do reteste:

- `cargo build --release --offline --locked -j 2 -p spark-rust`: exit 0,
  perfil optimized, 0,63 s usando os artefatos/cache do build anterior de 21m54s.
  Não é recompilação clean.
- `deploy/install.sh /audit/install`: exit 0. Aliases reais executados pelo PATH,
  ajuda exit 0, opção inválida exit 2 nos três programas; consulta distribuída passou.
- Dockerfile padrão, `WITH_JVM=0`: build passou; CLI na imagem 6/6 passou.
  A imagem é idêntica por ID à da auditoria inicial porque os binários Rust
  não mudaram. Tag original do usuário preservada.
- Compose: cinco serviços subiram, dois workers ALIVE; consulta via porta publicada
  passou. Novo override real validado com `config` e `up --wait`; omitir o CIDR
  é recusado explicitamente. Tags/portas do fixture continuam isoladas.
- Kubernetes: manifesto final aplicado sem patches em `spark-rust-audit-final`.
  Master, Connect e dois workers Ready; todos os contadores de reinício iguais a
  zero. Os IPs anunciados na consulta coincidem com os IPs atuais dos pods.
- Consulta em cada caminho: `count(*)=1000`, `sum(id)=499500` sobre `range(1000)`.
  Nos caminhos distribuídos, histórico SUCCESSFUL no master; TLS entre containers
  também testado em modo Connect local, sem alegar mTLS interno.
- TLS: consulta positiva passou; quatro negativos passaram (CA não confiável,
  nome incorreto, token ausente, token inválido).
- `git diff --check`: passou. `target/` em 51 GB, abaixo do teto de 100 GB.

Evidências desta rodada: `target/deploy_audit/2026-12-16-fixes/`.
`k8s-final-verification.json` registra SHA-256 do manifesto final, pods e
contadores; `k8s-final-query.json` registra os IPs realmente usados e o resultado.
Scripts e manifestos de fixture também são preservados, sem chaves privadas
ou kubeconfigs.

Durante o reteste, a combinação inicial de publishNotReadyAddresses e espera
pelo DNS local ainda permitiu uma falha transitória no scheduler. Por isso a
correção final anuncia o IP do pod e espera a porta do scheduler. As rodadas
intermediárias ficam nos logs, não são declaradas como validação final.
Uma tentativa do harness reutilizou portas ainda ocupadas por uma rodada anterior;
seus resultados foram descartados (`discarded-port-collision-*`). O reteste final
usou portas exclusivas, verificou que os port-forwards continuavam ativos e
comparou os hosts da consulta aos IPs dos pods do namespace final.

Limites mantidos: Kind de nó único, Kubernetes v1.27.3, PVC hostPath de teste;
não valida enforcement de NetworkPolicy, storage RWX entre máquinas, TLS de
cluster/logs, `WITH_JVM=1`, produção, build clean ou todas as funcionalidades SQL.
A preparação apt do container foi interrompida por lentidão; o cliente foi
preparado em venv por pip usando imagem Python existente. Isso não é falha
do projeto; os comandos de build e instalador concluíram com exit 0.

## Auditoria inicial — antes das correções

## Escopo e identidade

Snapshot Git `eaf3e292cb0da316f785f3fbef0d0dbd6bea41f6`, somente leitura no Docker.
Nenhuma implementação ou manifesto de implantação é corrigido durante a validação.
Os artefatos release existentes são reutilizados pelo Cargo: este teste não é um build clean.

O build usa o perfil release padrão, sem substituir o nível de otimização,
com `cargo build --release --offline --locked -j 2 -p spark-rust`.
O container de build tem 3 CPUs e 6 GiB de memória; o `target/` do projeto é
monitorado para permanecer abaixo de 100 GB.

## Nomes que precisam funcionar

| Contexto | Nomes/comandos do projeto |
|---|---|
| Instalador nativo | `spark-rust-master`, `spark-rust-worker`, `spark-rust-connect` no PREFIX/bin |
| Artefatos Cargo release | `master`, `worker`, `connect`, `sql`, `spark-rust` |
| Docker Compose | comandos `master`, `worker`, `connect` na imagem |
| Kubernetes | recursos `spark-rust-master`, `spark-rust-worker`, `spark-rust-connect`; executáveis `master`, `worker`, `connect` |

## Plano executado

- Build release de todos os binários do pacote.
- `deploy/install.sh` com prefixo temporário; ajuda, erro para opção inválida e startup dos nomes instalados; consulta distribuída via PySpark Connect.
- Build do Dockerfile padrão (`WITH_JVM=0`) com os binários release; tag de auditoria própria, preservando `spark-rust:local` do usuário.
- Compose derivado do exemplo: imagem, portas publicadas e IPAM da rede são substituídos para isolar o teste; comandos, ambiente e volumes seguem o exemplo.
- Manifesto Kubernetes original em Kind temporário. A imagem de auditoria recebe alias `spark-rust:local` apenas no containerd desse Kind, sem retag global no host.

## Condições de Kubernetes

O Kind local disponível usa Kubernetes v1.27.3 e um único nó. A validação
não equivale a teste em nuvem, cluster de vários nós ou suporte a versões futuras.
O exemplo pressupõe um PVC `spark-rust-data`; a auditoria fornece um PV/PVC
hostPath compartilhado entre pods nesse único nó, com permissões de escrita.
Esse fixture não comprova comportamento de um storage RWX real entre máquinas.

O manifesto não define Service para Connect. O teste acessa o Deployment
por port-forward; essa condição será registrada com o resultado funcional.
NetworkPolicy e TLS não serão declarados validados apenas porque os pods iniciaram.

## Resultados

| Teste | Resultado |
|---|---|
| Build release padrão, offline/locked | PASSOU, 21m54s, perfil optimized; cache reutilizado |
| Instalador real em prefixo temporário | PASSOU; três aliases executáveis, modo 0755 |
| Aliases instalados: `--help` / opção inexistente | 6/6; códigos 0 / 2 respectivamente |
| Aliases: master + worker + Connect | PASSOU; consulta distribuída e histórico no master |
| Binários release `spark-rust` e `sql` | PASSARAM, exit 0 |
| Dockerfile original, `WITH_JVM=0` | PASSOU; imagem construída com os artefatos release |
| Docker `master`, `worker`, `connect`: ajuda/erro | 6/6, códigos 0 / 2 |
| Compose original: validação de configuração | PASSOU |
| Compose isolado: cinco serviços iniciados | PASSOU após IPAM explícito; dois workers ALIVE |
| Compose: consulta via localhost publicado | PASSOU; histórico SUCCESSFUL no master |
| Kubernetes: manifesto original, dry-run servidor | PASSOU; isso não detecta falhas de execução |
| Kubernetes: implantação original | FALHOU, master encerra e workers não registram |
| Kubernetes: dois ajustes somente diagnósticos | PASSOU; dois workers ALIVE, consulta e histórico SUCCESSFUL |

Todas as consultas funcionais usam PySpark Client 4.3.0:
`SELECT count(*) AS n, sum(id) AS total FROM range(1000)` → `(1000, 499500)`.
Isso comprova o caminho básico de instalação e execução distribuída, não toda
a funcionalidade SQL nem carga prolongada.

## Lista de erros e estado de correção

| ID | Achado e evidência | Estado no repositório |
|---|---|---|
| K1 — bloqueante | Kubernetes injeta `SPARK_RUST_MASTER_PORT=tcp://<service-ip>:7077` por causa do Service `spark-rust-master`. `apps/spark-rust/src/bin/master.rs` tenta converter essa variável em número e encerra com `ParseIntError { kind: InvalidDigit }`. | **NÃO CORRIGIDO.** No Kind temporário, `enableServiceLinks: false` no pod do master eliminou a falha. Alternativa: porta explícita. Fonte não alterada. |
| K2 — bloqueante | Após eliminar K1, o registro do executor falha: DNS `spark-rust-worker-0.spark-rust-worker` indisponível antes de Ready. O master precisa conectar na porta 50052 durante o registro, criando dependência circular com publicação DNS do Service headless. | **NÃO CORRIGIDO.** `publishNotReadyAddresses: true` no Service do worker, apenas no Kind, permitiu registro dos dois workers e consulta distribuída. Fonte não alterada. |
| D1 — documentação/cliente | PySpark 4.3.0 com token e hostname diferente de `localhost` escolhe TLS. Nosso primeiro teste com `127.0.0.1` e token contra Connect sem TLS falhou com `WRONG_VERSION_NUMBER` e timeout. `use_ssl=false` não basta nessa combinação. O exemplo da doc com IP remoto e token omite configurar TLS no servidor. | **PENDENTE na documentação remota.** Fixture local corrigido para `localhost`, que usa credenciais locais gRPC; passou. Docker documenta localhost e passou. Não houve teste em máquinas remotas nem TLS completo. |
| E1 — ambiente | Compose não conseguiu criar a rede padrão: `all predefined address pools have been fully subnetted`. | **CONTORNADO no teste**, sem alterar Docker global. Inventário de rotas/redes confirmou `10.250.16.0/24` livre; IPAM explícito no YAML temporário permitiu subir. Não é falha do executável. |
| O1 — observabilidade | Workers anunciam que logs não são servidos em `0.0.0.0:50053` sem `SPARK_RUST_CLUSTER_TLS_*`. | **SEM ALTERAÇÃO**, restrição deliberada de segurança; não impede consulta. Logs remotos de workers não foram habilitados neste teste. |
| B1 — warnings | Build release emite avisos de imports/variáveis/código não usados, APIs obsoletas, documentação ausente e visibilidade privada. Lista completa em `release-warnings.json` e locais exatos em `release-build.log`. | **NÃO CORRIGIDOS**; nenhum erro de compilação, build exit 0. |

A primeira consulta Kubernetes após os ajustes ainda recebeu erro DNS na
porta 50051; uma nova execução, com os pods registrados e DNS disponível,
passou. Logs de ambas estão preservados. Não houve alteração de implementação
para mascarar resultados.

## Evidências e limites

Evidências em `target/deploy_audit/2026-12-16/`: logs de build/instalação,
JSONs das consultas e CLI, configurações de teste e logs das falhas Kubernetes.
Não se arquivam kubeconfigs, chaves ou credenciais pessoais; os tokens dos
fixtures são sintéticos, exclusivos desta auditoria.

Imagem temporária: `spark-rust:codex-release-20261216`, ID
`sha256:754f2a464e325c6d517c86c2fef8e479ee956a823f12810fcbd5208778b9015d`.
A imagem preexistente `spark-rust:local` não é substituída. Compose usou portas
18082/15092 no host e sub-rede própria; os comandos e configurações dos
serviços são os do exemplo, exceto a tag e as portas publicadas.

`deploy/docker/build.sh` recebeu validação sintática; suas etapas foram
executadas separadamente (Cargo release, cópia e Dockerfile original), para
não sobrescrever a tag do usuário. A execução integral literal desse script,
o caminho `WITH_JVM=1`, instalação no prefixo padrão `~/.local`, build clean,
cluster multi-host, TLS, enforcement da NetworkPolicy, storage RWX real e
rollout em produção **não foram validados** nesta rodada. Esses limites não
invalidam os testes dos aliases, do release ou da imagem padrão acima.


Limpeza concluída: Compose próprio (incluindo volumes), Kind, builder e tag de auditoria removidos. ID original de `spark-rust:local` conferido e preservado. Nenhum container desta auditoria permanece. Artefatos release/cache compartilhados mantidos; `target/` em 51 GB, abaixo de 100 GB.

Limpeza da rodada de correções concluída: Compose/volumes/rede próprios, Kind, servidor TLS, builder, tag e staging removidos; chaves sintéticas e kubeconfigs apagados. Imagem spark-rust:local e contexto Kubernetes originais preservados. Evidências finais em target/deploy_audit/2026-12-16-fixes/. Cache/release mantidos e target51GB.
