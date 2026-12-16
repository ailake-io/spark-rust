**Português** | [English](../en/platform.md)

# Plataforma: Unity Catalog, pipelines, jobs e ingestão

O master serve uma plataforma no estilo Databricks junto do cluster, com APIs
REST no formato das do Databricks e uma UI web em `http://<master>:8080`.
Toda chamada em `/api` exige `Authorization: Bearer $SPARK_RUST_TOKEN` (veja
[implantação](implantacao.md#segurança)).

## Unity Catalog

Nomes em três níveis (`catalogo.schema.tabela`), tabelas Delta, volumes,
grants e linhagem. Sessões Connect usam o catálogo quando iniciadas com
`SPARK_RUST_UC_URL` (um master) ou `SPARK_RUST_UC_DIR` (diretório local):

```sql
CREATE TABLE main.default.vendas AS SELECT * FROM VALUES (1, 'a', 10.5) AS t(id, nome, valor);
INSERT INTO main.default.vendas VALUES (2, 'b', 3.0);
SELECT sum(valor) FROM main.default.vendas;
DROP TABLE main.default.vendas;
```

Os grants valem para sessões iniciadas com `SPARK_RUST_UC_PRINCIPAL=<usuário>`
(`USE_CATALOG`, `USE_SCHEMA`, `SELECT`, `MODIFY`, ...):

```bash
curl -X PATCH -H "Authorization: Bearer $T" http://master:8080/api/2.1/unity-catalog/permissions/table/main.default.vendas \
  -d '{"changes":[{"principal":"bob","add":["SELECT"]}]}'
```

API (`/api/2.1/unity-catalog`): `catalogs`, `schemas`, `tables`, `volumes`
(GET/POST, e GET/DELETE pelo nome completo), `permissions/{securable}/{nome}`
(GET/PATCH), `lineage/{tabela}` (GET).

## Pipelines declarativos (estilo Lakeflow)

Arquivos SQL com streaming tables, materialized views, expectations e CDC:

```sql
CREATE OR REFRESH STREAMING TABLE bronze AS
  SELECT * FROM STREAM(read_files('s3://landing/pedidos', format => 'csv'));
CREATE OR REFRESH MATERIALIZED VIEW silver (
  CONSTRAINT positivo EXPECT (valor > 0) ON VIOLATION DROP ROW
) AS SELECT id, valor FROM bronze;
CREATE STREAMING TABLE clientes;
AUTO CDC INTO clientes FROM STREAM(mudancas) KEYS (id)
  APPLY AS DELETE WHEN op = 'D' SEQUENCE BY ts COLUMNS * EXCEPT (op) STORED AS SCD TYPE 1;
```

Streaming tables são incrementais (cada atualização lê só arquivos novos);
`ON VIOLATION FAIL UPDATE` interrompe a atualização. API (`/api/2.0/pipelines`):
criar/listar, obter/apagar, `{id}/updates` (iniciar, listar), `{id}/events`,
`{id}/stop`.

## Jobs

DAGs de tarefas SQL, Python e de pipeline, com dependências, retentativas,
timeouts, agendamento cron e cancelamento; tarefas que dependem de uma que
falhou terminam como `UPSTREAM_FAILED`. API (`/api/2.2/jobs`): `create`,
`reset`, `delete`, `list`, `get`, `run-now`, `runs/list`, `runs/get`,
`runs/cancel`.

```json
{"name": "noturno", "tasks": [
  {"task_key": "carga", "sql_task": {"query": "INSERT INTO main.default.t SELECT ..."}, "max_retries": 2},
  {"task_key": "relatorio", "depends_on": [{"task_key": "carga"}], "spark_python_task": {"python_file": "/jobs/relatorio.py"}}
]}
```

Tarefas de notebook (`"notebook_task": {"notebook_path": "/jobs/relatorio", "base_parameters": {"n": "10"}}`)
rodam notebooks Jupyter (`.ipynb`) e notebooks fonte do Databricks
(`.py`/`.sql` com `# COMMAND ----------`; a extensão é opcional) como scripts
Python contra o Spark Connect. Células `%sql` rodam por `spark.sql` e são
exibidas, células `%md` são puladas; `spark`, `display`,
`dbutils.widgets.get` (`base_parameters`, sobrescritos pelos parâmetros do
job) e `dbutils.notebook.exit` estão disponíveis. `%sh`, `%pip`, `%run` e
outras linguagens fazem a tarefa falhar.

## Ingestão (estilo Lakeflow Connect)

Cargas gerenciadas e incrementais para uma tabela:

- `files`: arquivos novos de uma pasta ou bucket (`csv`, `json`, `parquet`,
  ...), cada arquivo carregado uma vez;
- `query`: linhas de uma tabela ou `SELECT`, a partir de uma coluna de
  watermark.

```json
{"name": "landing", "source": {"type": "files", "path": "s3://landing/eventos", "format": "json"},
 "destination": {"catalog": "main", "schema": "raw", "table": "eventos"}, "trigger_interval_seconds": 300}
```

API (`/api/2.0/ingestion`): criar/listar, obter/apagar, `{id}/run`,
`{id}/pause`, `{id}/resume`.

## UI web

Visão geral do cluster, workers (clique num para ver as últimas 2000 linhas
de log), consultas em execução e concluídas (clique
numa para ver os stages: barra de progresso, tasks rodando e com falha,
linhas produzidas, plano físico e erro; consultas em execução podem ser
canceladas — `GET /api/ui/queries/{id}`, `POST /api/ui/queries/{id}/cancel`),
sessões Spark Connect (consultas por sessão, em execução e com falha, última
atividade; os jobs do cluster se chamam `connect <id>`, um id opaco da sessão, não o session id do cliente),
navegador do catálogo, jobs, pipelines e status das ingestões. Os grants são
editados em cada catálogo, schema, tabela e volume, e a aba Access lista todos
os grants de um usuário ou grupo, com conceder e revogar
(`GET /api/2.1/unity-catalog/grants` lista todos os grants). A aba Groups gerencia grupos
(`GET /api/2.1/unity-catalog/groups`, `PATCH .../groups/{nome}` com membros
em `add`/`remove`, `DELETE`). Para usuários com principal, criar tabela exige ser owner do schema ou catálogo ou ter USE_CATALOG, USE_SCHEMA e CREATE_TABLE, e apagar exige ser owner da tabela, schema ou catálogo; membros são usuários ou outros grupos, e grants
ou propriedade dados a um grupo valem para todos os membros, de forma
transitiva. `account users` contém todo mundo. O owner
muda na aba Catalog (card Owner) ou com `PATCH` em `catalogs/{nome}`,
`schemas/{nome}`, `tables/{nome}`, `volumes/{nome}` ou
`external-locations/{nome}` com `{"owner": …}`; o owner pode ser um grupo.

Row filters e column masks: na página da tabela (aba Catalog), ou com
`PATCH tables/{nome}` e `{"row_filter": "<SQL>", "column_masks":
{"<coluna>": "<SQL>"}}` (string vazia limpa). São expressões SQL sobre as
colunas da tabela em que `current_user()` e
`is_account_group_member('grupo')` se referem a quem lê (outras funções: as embutidas do DataFusion; funções temporárias de quem lê nunca são usadas); valem para todo
leitor autenticado como usuário (tokens de usuário no Spark Connect ou
`SPARK_RUST_UC_PRINCIPAL`), inclusive o owner, e os predicados da consulta
só veem os valores mascarados. Ler os arquivos da tabela direto pelo path
contorna o catálogo, então mantenha o storage das tabelas fora do alcance
dos usuários. A aba Locations lista, cria e apaga external
locations e edita owner e grants delas.

### Usuários, perfis e acesso

Usuários entram com um token pessoal: a aba Users (ou
`POST /api/2.1/unity-catalog/users/{nome}/token`) cria o usuário ou gera um
novo token; o token aparece uma vez e só o SHA-256 dele é guardado.
`GET .../users/me` mostra quem você é e seus grupos. Cada usuário tem um
perfil, escolhido na aba Users ou com `PATCH .../users/{nome}` e
`{"profile": "admin" | "writer" | "reader" | "custom"}`:

| Perfil | O que é | Sessão Spark Connect |
|---|---|---|
| `admin` | flag de administrador do usuário | sem restrição: UDFs, paths, artefatos, qualquer config |
| `writer` | membro do grupo `writers` | restrita |
| `reader` | membro do grupo `readers` | restrita |
| `custom` | só os grants e grupos que você der | restrita |

Um metastore novo cria `readers` (USE_CATALOG, USE_SCHEMA, SELECT no
catálogo `main`) e `writers` (o mesmo mais MODIFY); mude os grants deles na
aba Access como os de qualquer grupo. Quem decide tudo continua sendo
grants, propriedade, row filters e column masks; o perfil só define o grupo
e a flag de administrador.

Sessões restritas não rodam código do usuário e só tocam tabelas do Unity
Catalog:

- relações: SQL, `spark.table`/`read.table` e operações relacionais de
  DataFrame (select, filter, join, agregação, janela, sort, union,
  `createDataFrame`, `range`, views temporárias locais com nome simples (não globais nem qualificadas), `describe`/`summary`, …);
  sem `mapInPandas`/`applyInPandas`/`cogroup`, ML, leitura de arquivos ou
  artefatos em cache;
- SQL: exatamente uma consulta, ou um `INSERT INTO`/`INSERT OVERWRITE` em
  tabela (com parser, não por palavra-chave); sem DDL, `SET`, `ADD JAR`,
  `INSERT … DIRECTORY`, `SELECT … INTO` ou vários comandos;
- todo plano: só lê tabelas do Unity Catalog (ou linhas já em memória, como
  `createDataFrame`), só escreve em tabelas do Unity Catalog, só usa as
  funções embutidas com que a sessão começou (nada de funções Python, JVM
  ou outras definidas pelo usuário), sem `COPY`, DDL ou statements;
- escrita: `INSERT`, `insertInto`, `saveAsTable` (append/overwrite) e
  `writeTo(...).append()` em tabelas `catalogo.schema.tabela` existentes
  (exige MODIFY); sem paths, opções de path ou tabelas novas;
- configs: só `spark.sql.session.timeZone`, `spark.sql.ansi.enabled`,
  `spark.sql.shuffle.partitions`, `spark.sql.caseSensitive`,
  `spark.sql.execution.arrow.pyspark.enabled` e
  `spark.sql.repl.eagerEval.*`; sem artefatos.

Recusas são erros `[INSUFFICIENT_PERMISSIONS]`. O que passar disso (UDFs,
arquivos, tabelas novas) é para administradores, ou para pipelines e jobs
de administradores.

O servidor Spark Connect aceita tokens de usuário quando `SPARK_RUST_UC_URL`
(ou `SPARK_RUST_UC_DIR`) está definido, além do `SPARK_RUST_TOKEN`
(`sc://host:15002/;token=srpat-…`); sessões de usuários diferentes ficam
separadas. O token é revalidado no Unity Catalog a cada 30 segundos no
máximo, então um token trocado ou apagado, ou uma mudança de perfil, pode
levar até 30 segundos para valer (mudança de perfil vale para sessões
novas). Na UI e nas APIs REST, quem não é administrador só pode chamar
`users/me`. O token da plataforma (`--token`) é sempre administrador; sem
ele, só loopback é servido e quem chama sem bearer é administrador.

Escritas de DataFrame em tabelas do Unity Catalog (`insertInto`,
`saveAsTable`, `writeTo`) funcionam em qualquer sessão; rodam como SQL,
então grants e policies da tabela valem.
