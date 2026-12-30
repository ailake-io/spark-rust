**Português** | [English](../en/deployment.md)

# Implantação

Sem JVM, Hadoop ou YARN. Três programas:

| Programa | Papel | Portas |
|---|---|---|
| `master` | scheduler, UI web, APIs de Unity Catalog, Jobs, Pipelines e Ingestão | 7077 (cluster), 8080 (UI/API) |
| `worker` | executa tarefas e faz shuffle via Arrow Flight | 50051, 50052 |
| `connect` | endpoint Spark Connect para PySpark, Scala/Java e outros clientes Spark | 15002 |

Sem master, o `connect` executa as consultas no próprio processo (modo local).

## Uma máquina

```bash
deploy/install.sh                      # compila e instala em ~/.local/bin
spark-rust-master &                    # 127.0.0.1:7077, UI http://127.0.0.1:8080
spark-rust-worker 127.0.0.1:7077 &
SPARK_RUST_MASTER=sr://127.0.0.1:7077 spark-rust-connect
```

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate()
```

## Várias máquinas

```bash
# master (10.0.0.1)
spark-rust-master --host 10.0.0.1 --token "$TOKEN" --data-dir /srv/spark-rust
# cada worker
spark-rust-worker 10.0.0.1:7077 --bind 10.0.0.2 --host 10.0.0.2 --cores 8 --work-dir /srv/spark-rust
# Connect (qualquer máquina)
SPARK_RUST_MASTER=sr://10.0.0.1:7077 SPARK_RUST_TOKEN="$TOKEN" \
SPARK_RUST_UC_URL=http://10.0.0.1:8080 SPARK_RUST_UC_TOKEN="$TOKEN" \
SPARK_RUST_TLS_CERT=/etc/spark-rust/connect.pem SPARK_RUST_TLS_KEY=/etc/spark-rust/connect.key \
SPARK_RUST_CONNECT_ADDR=10.0.0.3:15002 spark-rust-connect
```

```bash
# No cliente, antes de iniciar o processo Python
export GRPC_DEFAULT_SSL_ROOTS_FILE_PATH=/etc/spark-rust/ca.pem
```

```python
spark = SparkSession.builder.remote(
    "sc://10.0.0.3:15002/;use_ssl=true;token=" + TOKEN
).getOrCreate()
```

O certificado do Connect precisa ser assinado pela CA confiada pelo cliente e
incluir o IP `10.0.0.3` no Subject Alternative Name (ou use um nome DNS coberto
pelo certificado na URL). Com PySpark 4.3, token com host remoto seleciona TLS;
`use_ssl=false` não desabilita isso. Para conexão local sem TLS com token,
use `localhost`, como no exemplo Docker.

Com `--host 0.0.0.0`, defina `SPARK_RUST_MASTER_ADVERTISE_HOST` com o nome
que os workers usam para alcançar o master (padrão: o hostname da máquina).

Os caminhos de dados precisam ser legíveis por todos os workers: um sistema de
arquivos compartilhado (NFS) no mesmo caminho, ou object storage (`s3://`,
`gs://`, `abfss://`).

## Docker

Imagens Linux multi-arch publicadas (`linux/amd64` e `linux/arm64`) ficam no
GitHub Container Registry em `ghcr.io/ailake-io/spark-rust`:

```bash
# Subir com a imagem publicada no GHCR (padrão em deploy/docker/compose.yaml)
SPARK_RUST_TOKEN=$(openssl rand -hex 24) docker compose -f deploy/docker/compose.yaml up

# Ou compilar localmente (com Java + bridge JVM opcional)
deploy/docker/build.sh                  # binários release + imagem spark-rust:local
WITH_JVM=1 deploy/docker/build.sh       # idem, com Java e o bridge JVM (UDFs Java/Scala)
SPARK_RUST_IMAGE=spark-rust:local SPARK_RUST_TOKEN=$(openssl rand -hex 24) \
  docker compose -f deploy/docker/compose.yaml up
```

Master, dois workers, Connect e SeaweedFS (S3 em `http://s3:8333` dentro da
rede). UI em http://localhost:8080 (pede o token), Connect em
`sc://localhost:15002/;token=...`. Cada container é limitado a `NODE_MEMORY`
(padrão `3g`).

Se o Docker informar `all predefined address pools have been fully subnetted`,
escolha uma sub-rede livre, sem sobreposição com rotas do host ou redes Docker,
e use o override opcional (o CIDR abaixo é apenas exemplo):

```bash
SPARK_RUST_TOKEN="$TOKEN" SPARK_RUST_SUBNET=10.250.16.0/24 \
  docker compose -f deploy/docker/compose.yaml -f deploy/docker/compose-subnet.yaml up
```

## Kubernetes

`deploy/k8s/spark-rust.yaml`: Deployment do master, StatefulSet de workers,
Deployment do Connect e seu Service `spark-rust-connect`, token vindo de um
Secret, o volume ReadWriteMany `spark-rust-data` (20 Gi; ReadWriteOnce basta
num nó só, como kind ou minikube) com o warehouse
(`SPARK_RUST_WAREHOUSE_DIR=/data/warehouse`, compartilhado para os workers
gravarem onde o Connect lê) e uma NetworkPolicy que mantém as portas do cluster
privadas. Os workers drenam no SIGTERM (tarefas em execução terminam) antes de
sair; escale com `kubectl scale statefulset spark-rust-worker --replicas N`.

O manifesto desativa as variáveis automáticas de Services para evitar colisão
com `SPARK_RUST_MASTER_PORT`. Os workers anunciam seu IP de pod ao scheduler,
evitando a corrida de publicação DNS durante o registro. O Service headless
também publica nomes antes de `Ready`. Um initContainer espera a porta do
scheduler antes de iniciar o worker. Crie o Secret antes de aplicar o
manifesto. Para acesso local ao Connect:

```bash
kubectl port-forward svc/spark-rust-connect 15002:15002
```

Use `sc://localhost:15002/;token=...` nesse túnel.

## Object storage

Credenciais e endpoints vêm das variáveis padrão em cada nó:
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_ENDPOINT`
(+ `AWS_ALLOW_HTTP=true` para servidores S3 locais), `GOOGLE_SERVICE_ACCOUNT`,
`AZURE_*`.

Todos os formatos, Delta e Iceberg são lidos e gravados ali. Commits Delta e
Iceberg usam as gravações condicionais do storage (S3 `If-None-Match`, GCS
`ifGenerationMatch=0`, Azure `If-None-Match`), então gravadores concorrentes na
mesma tabela nunca perdem um commit. Validado contra S3 (moto, floci,
SeaweedFS, MinIO), Azure (Azurite, floci-az, inclusive namespace hierárquico) e GCS
(floci-gcp); os emuladores de GCS ignoram a pré-condição, então commits
concorrentes no GCS foram conferidos só pelo código do cliente.

O Object Storage da Oracle Cloud (OCI) usa `oci://bucket@namespace/caminho`,
como o conector HDFS da Oracle, pela API compatível com S3 da OCI: defina
`OCI_REGION` (por exemplo `us-ashburn-1`) e uma Customer Secret Key como
`OCI_ACCESS_KEY_ID`/`OCI_SECRET_ACCESS_KEY` (as variáveis `AWS_*` também
servem). O endpoint `https://<namespace>.compat.objectstorage.<region>.oraclecloud.com`
vem do caminho; `OCI_S3_ENDPOINT` o substitui.

## Alta disponibilidade

Rode dois ou mais masters com o mesmo `SPARK_RUST_HOME` em storage
compartilhado (NFS, volume ReadWriteMany). Um segura um lock exclusivo em
`leader.lock` e atende; os outros esperam como standby, sem escutar, e
assumem quando o líder sai (o estado de catálogo, jobs, pipelines e
ingestão fica nesse diretório). Passe a lista inteira para workers e
servidores Connect, `SPARK_RUST_MASTER=sr://m1:7077,m2:7077`: eles usam o
que estiver escutando. Um worker sai quando seu master some, então rode-o
sob um supervisor que o reinicie (Docker `restart: unless-stopped`,
Kubernetes, systemd `Restart=always`). Coloque a porta da UI/REST atrás de
um load balancer que cheque `/health` e aponte `SPARK_RUST_UC_URL` para ele.
O lock precisa de um sistema de arquivos com `flock` funcionando (disco
local, NFSv4).

## Segurança

- `SPARK_RUST_TOKEN` / `--token`: token bearer da UI web, das APIs REST e do
  Spark Connect. Sem token, o master se recusa a servir UI/API fora do
  loopback, porque jobs executam SQL e Python.
- `SPARK_RUST_TLS_CERT` / `SPARK_RUST_TLS_KEY` (PEM): TLS no Spark Connect.
  Coloque a UI web atrás de um proxy reverso com TLS.
- As portas de scheduler/worker (7077, 50051-50052) usam **TLS mútuo** quando
  `SPARK_RUST_CLUSTER_TLS_CERT`, `SPARK_RUST_CLUSTER_TLS_KEY` e
  `SPARK_RUST_CLUSTER_TLS_CA` (arquivos PEM) estão definidos em todo master,
  worker e servidor Connect: cada nó só aceita pares que apresentem um
  certificado assinado por essa CA. Os certificados precisam do nome
  `spark-rust-cluster` (ou `SPARK_RUST_CLUSTER_TLS_DOMAIN`) e permitir uso
  como servidor e cliente:

  ```bash
  openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 3650 -subj "/CN=spark-rust-ca"
  openssl req -newkey rsa:2048 -nodes -keyout node.key -out node.csr -subj "/CN=node"
  printf "subjectAltName=DNS:spark-rust-cluster\nextendedKeyUsage=serverAuth,clientAuth\n" > ext
  openssl x509 -req -in node.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out node.pem -days 825 -extfile ext
  ```

  Sem eles as portas não têm autenticação: escutam em 127.0.0.1 por padrão, o
  Docker Compose as mantém na rede interna e o manifesto Kubernetes as
  restringe com NetworkPolicy.
- UDFs Java/Scala e `mapInPandas` Python distribuído (`PythonMapPartitionsExec`)
  enviados aos workers são assinados (HMAC) com `SPARK_RUST_CLUSTER_SECRET` (ou
  `SPARK_RUST_TOKEN`); sem segredo o cluster os recusa.
- Usuários: dê a cada pessoa um token próprio (aba Users) com um perfil, em
  vez de compartilhar o `SPARK_RUST_TOKEN`. Quem não é administrador recebe
  sessões Spark Connect restritas (sem UDFs, paths ou artefatos), então só
  administradores rodam código junto das credenciais do servidor; defina
  `SPARK_RUST_UC_URL` e `SPARK_RUST_UC_TOKEN` no servidor Connect para ele
  validar os tokens. Veja [plataforma](plataforma.md#usuários-perfis-e-acesso).
- Os workers servem as linhas de log recentes ao master na porta + 2
  (`--log-port`): com `SPARK_RUST_CLUSTER_TLS_*`, por TLS mútuo (só quem
  tem certificado assinado pela CA do cluster lê; nenhum token é enviado);
  sem isso, só em loopback.
- Sem token, requisições que alteram estado (POST, PATCH, DELETE) vindas de
  outro site num navegador são recusadas (CSRF).
- Sem token, a UI/API só responde a requisições com Host
  localhost/127.0.0.1 (proteção contra DNS rebinding).
- Caminhos diretos `s3://`/`gs://`/`abfss://` usam as credenciais do nó, como
  no Spark; `SPARK_RUST_ALLOWED_BUCKETS=s3://a,s3://b` limita aos buckets
  listados (Azure: `abfss://container@conta.dfs.core.windows.net`). Os grants do Unity Catalog valem para tabelas do catálogo, não
  para caminhos diretos.
- Os grants do Unity Catalog são aplicados às sessões Connect iniciadas com
  `SPARK_RUST_UC_PRINCIPAL`. Como no Databricks, `CREATE TABLE ... LOCATION`
  exige `USE_CATALOG`, `USE_SCHEMA` e `CREATE_TABLE` no schema, mais
  `CREATE_EXTERNAL_TABLE` numa external location que contenha o caminho
  (`POST /api/2.1/unity-catalog/external-locations` com `name` e `url`,
  depois `PATCH .../permissions/external_location/<nome>`). External
  locations não podem se sobrepor, e nenhuma tabela pode dividir storage com
  outra tabela, um volume ou o storage gerenciado.
- Arquivos de texto em object storage são lidos em streaming, linha a linha
  (uma partição por arquivo, linhas de até 256 MiB); `wholetext` mantém os
  limites de 64 MiB por arquivo / 256 MiB no total. ORC é lido por faixas de
  bytes.

## Variáveis de ambiente

| Variável | Usada por | Significado |
|---|---|---|
| `SPARK_RUST_CONNECT_ADDR` | connect | endereço de escuta (padrão `127.0.0.1:15002`) |
| `SPARK_RUST_MASTER` | connect | `sr://host:7077` para rodar no cluster |
| `SPARK_RUST_TOKEN` | todos | token bearer (UI, APIs, Connect) e segredo padrão do cluster |
| `SPARK_RUST_CLUSTER_SECRET` | todos | chave que assina UDFs JVM e `mapInPandas` distribuído enviados aos workers |
| `SPARK_RUST_CLUSTER_TLS_CERT`, `_KEY`, `_CA` | todos | TLS mútuo do cluster (arquivos PEM) |
| `SPARK_RUST_TLS_CERT`, `SPARK_RUST_TLS_KEY` | connect | certificado e chave TLS (PEM) |
| `SPARK_RUST_HOME` / `--data-dir` | master | estado de catálogo, jobs e pipelines |
| `SPARK_RUST_MASTER_ADVERTISE_HOST` | master | nome usado pelos workers para callbacks |
| `SPARK_RUST_UC_URL`, `SPARK_RUST_UC_TOKEN` | connect | Unity Catalog servido por um master |
| `SPARK_RUST_UC_DIR` | connect | diretório local do Unity Catalog (sem master) |
| `SPARK_RUST_UC_PRINCIPAL` | connect | usuário cujos grants são aplicados |
| `SPARK_RUST_ALLOWED_BUCKETS` | todos | lista de buckets permitidos para caminhos diretos |
| `SPARK_RUST_WAREHOUSE_DIR` | connect | local do `saveAsTable` |
| `SPARK_RUST_ARTIFACT_DIR` | connect, worker | JARs enviados (compartilhado por todos os nós num cluster) |
| `SPARK_RUST_PLUGIN_HOME` | connect, worker | bridge JVM instalado (iniciado no primeiro uso); habilita UDFs Java/Scala, `CREATE FUNCTION ... AS 'classe'`, JDBC, `reflect`, formatos de imagem exclusivos do ImageIO, formatos Hadoop do RDD e callbacks de streaming Scala |
| `SPARK_RUST_PLUGIN_CLASSPATH` | connect, worker | JARs extras para o bridge JVM (drivers JDBC, UDFs) |
| `SPARK_RUST_PLUGIN_TIMEOUT_SECONDS` | connect, worker | timeout das chamadas JVM (padrão 300) |
| `SPARK_RUST_PLUGIN_ADDR` | connect, worker | endereço de um bridge já rodando (padrão `http://127.0.0.1:15053`) |
| `SPARK_RUST_PLUGIN_TOKEN` | connect, worker, bridge | segredo do bridge; gerado por processo quando o motor inicia o bridge, obrigatório nos dois lados ao rodá-lo à mão |
| `SPARK_RUST_PLUGIN_BIND` | bridge | endereço de escuta do bridge (padrão `127.0.0.1`) |
| `SPARK_HOME` | connect | distribuição Spark 4.3 cujo `jars/connect-repl` traz o cliente Connect JVM usado pelos callbacks Scala |
| `SPARK_RUST_DUCKDB` | connect | executável `duckdb` do plugin DuckDB/DuckLake |
| `SPARK_RUST_DUCKDB_QUERY` | connect | `1` habilita `format("duckdb")` com SQL do cliente |
| `SPARK_RUST_PYTHON_EXECUTABLE` | connect, worker | Python usado nas UDFs Python |
| `SPARK_RUST_AVRO_SCHEMA_CA_CERT` | connect | certificado CA PEM adicional para `avroSchemaUrl` HTTPS (também lê `SSL_CERT_FILE`) |
| `SPARK_RUST_PYSPARK_HASH_PROFILE` | connect, worker | perfil de hash CPython do `engine-rdd` (`auto`, `siphash13`, `siphash24`) |
| `SPARK_RUST_CARTESIAN_SPILL_BYTES` | connect, worker | limiar de spill em disco por tarefa do `cartesian` RDD Python em bytes (padrão `4194304`) |
| `SPARK_RUST_EXECUTOR_TIMEOUT_SECS` | master | tempo limite de heartbeat para declarar um worker morto e reescalonar tarefas (padrão 180) |
| `SPARK_RUST_EXPIRE_DEAD_EXECUTOR_SECS` | master | intervalo de varredura de workers mortos (padrão 15) |
| `SPARK_RUST_EXECUTOR_HEARTBEAT_SECS` | worker | intervalo de heartbeat do worker para o master (padrão 60) |
| `RUST_LOG` | todos | nível de log (`warn` por padrão) |

## Lacunas conhecidas

- Em cluster, texto remoto no modo linha ainda passa pelo driver (não tem
  forma de scan de arquivo), então texto muito grande deve ser dividido em
  vários arquivos.
- Numa troca de master, consultas de leitura que ainda não tinham devolvido
  linhas são reenviadas ao novo líder (esperando até
  `SPARK_RUST_FAILOVER_TIMEOUT_SECS`, padrão 120); escritas em staging
  (Parquet, CSV, JSON, Avro) repetem automaticamente no novo líder via cache
  de líder ativo, e informar `commitId` (ou `spark.rust.write.commitId`)
  habilita o protocolo em duas fases com fencing de lease do
  `WriteCommitLedger`: lock exclusivo com lease e geração (`O_CREAT|O_EXCL`
  local / `PutMode::Create` em object store), heartbeat automático de lease
  durante staging/backup/promoção/commit, manifesto `.pending.json` em fases
  (`BackingUp`/`Promoting`) com preservação segura de backup em falha de
  restauração de overwrite, promoção não-destrutiva (`If-None-Match: *` /
  `hard_link`), criação exclusiva de `<commit_id>.json` (registrando `files` e
  `success_files`), limpeza cercada sem corrida validada ao vivo em MinIO
  `s3://` e recuperação idempotente de `_SUCCESS`.
  Consultas que já devolviam linhas falham e o cliente repete. Um
  master parado com SIGTERM antes termina as consultas em execução.
- Código com `SparkContext`/RDD não tem forma Spark Connect; veja
  [código JVM legado](jvm-legado.md).
