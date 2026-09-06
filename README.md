# Job-Analysis-ELT

An ELT pipeline that ingests job postings from public job-board APIs, models them
into a star schema, and reports on hiring trends — in-demand skills, locations,
seniority levels, and posting volume over time.

> **Status:** blueprint. No pipeline code is implemented yet.

## Architecture

```
  SOURCES                 EXTRACT + LOAD                       TRANSFORM + SERVE
                          (Python)                             (dbt / BigQuery / Looker Studio)
 ══════════             ══════════════════                    ═════════════════════════════════

 The Muse API ─┐
               │        ┌─────────────────────┐
 Adzuna        ├───────>│ one extractor per   │
 (future)      │        │ source:             │
               │        │  fetch → JSON on    │
 Other         ┘        │  disk → load        │
 (future)               └──────────┬──────────┘
                                   │
                                   v
                        ┌─────────────────────────┐
                        │  Postgres 16 (Docker)   │
                        │    raw.themuse_jobs     │
                        │    raw.<source>_jobs    │
                        │    raw.ingestion_runs   │
                        └──────────┬──────────────┘
                                   │
                                   │  replication job
                                   v
        ┌──────────────────────────────────────────────────────────┐
        │ BigQuery                                                 │
        │                                                          │
        │  raw ──> staging ──> intermediate ──> marts ─────────────┼──> Looker Studio
        │            ^                                             │
        └────────────┼─────────────────────────────────────────────┘
                     │
                  dbt run
                     └── the same models also target Postgres for fast local dev
```

Orchestration wraps the extract, load, and replication steps. It is deliberately
manual to begin with — see [Orchestration](#orchestration).

## Design decisions

### Transformation happens in the warehouse

dbt runs **inside BigQuery**, against raw data replicated there. Marts are not
built in Postgres and pushed up.

This is what puts the **T** last in ELT. The alternative — transform in Postgres,
publish finished marts to BigQuery — makes BigQuery a passive serving layer, so
every model change means re-running dbt *and* re-pushing the results. Two moving
parts where one will do.

dbt targets both databases from one codebase: `dev` points at the local Postgres
container for fast iteration on a small sample, `prod` points at BigQuery. The
models are identical, so a model proven locally is a model ready for the
warehouse. Where the two SQL dialects genuinely diverge, that is what dbt macros
and `adapter.dispatch` are for.

### Postgres is the classroom and the dev loop, not an architectural requirement

The shortest production path from an API to a warehouse is
`API → object storage → BigQuery → dbt`. Postgres in the middle is a hop that
adds a service to run, a schema to maintain, and a sync job to keep honest, in
exchange for nothing BigQuery cannot already do.

It is kept here on two explicit grounds:

- **It is where the learning is.** Docker, connection handling, DDL, idempotent
  loads, `jsonb`, indexing — none of that is encountered by landing straight in
  BigQuery.
- **It is a free, fast, offline dev environment.** It can be dropped and rebuilt
  without touching cloud quota or waiting on the network.

Both are good reasons. Neither is "the architecture needs it" — worth remembering
when defending this design to someone else.

### Sources converge in dbt, not at ingestion

Every API brings its own auth, pagination, rate limits, and payload shape, so
each source gets its **own extractor** writing to its **own raw table**. Nothing
tries to normalise across sources while data is still in flight.

Conforming happens in dbt staging: one `stg_<source>__jobs` model per source
renames that source's fields onto a shared column contract, and a union model
stacks them. Adding a second source is then a new extractor plus a new staging
model — an additive change, not a refactor.

This matters *now*, with one source, because it is the difference between adding
a file later and rewriting the pipeline later.

### Raw data lands verbatim

Payloads land as untyped `jsonb`, not shredded into typed columns. An upstream
field rename then cannot break ingestion — it becomes a dbt change instead of a
migration plus a backfill. Typing and flattening are dbt's job, in staging.

Extraction and loading stay separate steps with the filesystem between them.
Each crawl writes untouched JSON to disk before any row reaches Postgres, so the
loader can be re-run against a saved crawl without spending API quota.

### Scale, honestly

The Muse's Computer-and-IT category is a few thousand postings — roughly 150 KB
per crawl. A warehouse, a modelling layer, and a BI tool are all considerable
overkill for data that would fit in a spreadsheet, and the whole project sits
comfortably inside BigQuery's free tier (10 GB storage, 1 TB queries/month).

That is accepted on purpose. The deliverable is the engineering, not the insight.

## Layer contracts

Each layer has one job. Keeping those boundaries honest is most of what makes a
warehouse maintainable.

| Layer | Owns | Never does |
|---|---|---|
| `raw` | Verbatim source payloads, one table per source, plus run metadata. Append-only. | Reshape, rename, clean, or deduplicate |
| `staging` | One model per source. Types, renames, and flattens JSON onto a shared column contract. One row per source entity. | Join across sources, aggregate, apply business logic |
| `intermediate` | The hard, reusable middle: skill extraction from HTML, seniority normalisation, fanning one posting out into many skill rows. | Get consumed directly by a dashboard |
| `marts` | Analytics-ready facts and dimensions. The only layer Looker Studio reads. | Contain logic that belongs upstream |

### Skills extraction

Pulling `Python, dbt, Airflow` out of a posting's **HTML** description is the
hardest and most valuable part of this pipeline, so it earns a recorded decision
rather than being left as an implementation detail.

It belongs in **`intermediate`**, not in the Python extractor. Ingestion should
stay dumb: fetch bytes, store bytes. If extraction logic lives in Python, then
improving the skill dictionary means re-crawling the API. If it lives in dbt, the
same improvement is a `dbt run` over data already held.

The approach itself — dictionary matching, regex, or something heavier — is an
open decision.

## Components

| Component | Choice | Notes |
|---|---|---|
| Source API | The Muse v2 | Returns full HTML `contents` and an explicit `levels` field, which is what makes skills and seniority analysis viable |
| Extract + load | Python | `requests`, `psycopg` |
| Landing zone | Postgres 16 in Docker | Also the dbt `dev` target |
| Replication | *undecided* | See [Open decisions](#open-decisions) |
| Warehouse | BigQuery | dbt `prod` target |
| Transformation | dbt | `staging` → `intermediate` → `marts` |
| BI | Looker Studio | Reads `marts` only |
| Orchestration | Manual to start | See [Orchestration](#orchestration) |

### Orchestration

Nothing automated triggers a run yet. Runs are invoked by hand — a legitimate
starting point, but a deliberate one rather than an oversight. The box exists in
the design so the eventual scheduler has somewhere to go.

Whatever fills it must handle extract → load → replicate → `dbt build`, in that
order, failing loudly and leaving a queryable record of the outcome.

### Data quality

The layer that reveals when the pipeline is quietly lying:

- dbt tests — uniqueness and not-null on every model's grain, accepted values on
  categorical columns, relationship tests between facts and dimensions
- dbt source freshness on `raw`, so a silently dead extractor is visible
- row-count reconciliation between Postgres and BigQuery after replication
- `raw.ingestion_runs` — one row per invocation, so run outcomes are queryable
  without reading logs

## Tooling

This project is driven through graphical tools wherever a graphical tool is the
better instrument. The dividing line is not comfort, it is version control:

> **UI for inspecting. Files for defining.**

Anything that describes *what the pipeline is* — DDL, the compose file, dbt
models, configuration — lives in the repo as a file. Anything that merely looks
at the result is fair game for a GUI. A table clicked into existence works
exactly once; after a `docker compose down -v` neither its author nor anyone else
can rebuild it.

| Concern | Interface | Notes |
|---|---|---|
| Container lifecycle | **Docker Desktop** | Start/stop, logs, exec, volume deletion, resource usage |
| Stack creation | CLI | `docker compose up -d`. Docker Desktop cannot create a stack from a compose file — there is no such button |
| Postgres access | **DBeaver** | Windows build, connecting to `localhost:5433`. Schema browsing, SQL editor, `jsonb` viewer, ER diagrams |
| Landing-zone DDL | File, executed in DBeaver's SQL editor | Never the table designer — see below |
| Ingestion scripts | **VS Code debugger** | Breakpoints and a variable inspector beat `print`, and reveal the API payload shape far faster than reading JSON |
| Python environment | CLI | venv creation and `pip install` have no GUI |
| dbt runs | CLI — `dbt build`, `dbt test` | Unavoidable. dbt is a compiler, not an application; there is no click-to-transform interface in any dbt product |
| dbt visualisation | **`dbt docs serve`** | Local browsable lineage DAG, column documentation, compiled SQL. The best interface for understanding the project |
| Warehouse access | **BigQuery Console** | Ad-hoc SQL, schema browsing, and a cost estimate *before* the query runs — no good CLI equivalent |
| Dataset and IAM setup | **GCP Console** | Service-account creation and key download are click-only in practice |
| Dashboards | **Looker Studio** | Fully graphical; no CLI exists |
| Replication | CLI / script | Nothing graphical will move Postgres → BigQuery on a schedule |

### Decided: dbt Core locally, not dbt Cloud

dbt Cloud's browser IDE is a real UI and its free tier would cover a project this
size. It is rejected anyway, because it is incompatible with the two-target
design above.

dbt Cloud runs in dbt Labs' infrastructure and therefore **cannot reach a
Postgres container running on this laptop**. Making the `dev` target work from it
would mean exposing Postgres to the internet or running a tunnel. It also builds
from a git-hosted repo, so every iteration would require a push first.

The official **dbt VS Code extension** is the closest thing to a local dbt UI —
lineage, live previews, click-to-run. It requires the Fusion engine rather than
dbt Core, and Fusion's Postgres adapter arrived later than its Snowflake and
BigQuery ones, with reported failures on some version combinations. It is
therefore treated as an optional upgrade once the pipeline works, never as a
dependency: an incompatibility should be a shrug, not a blocker.

If dbt Cloud's UI ever becomes worth having, the honest change is not a tunnel.
It is dropping Postgres as the dbt dev target and using two BigQuery datasets
instead — a defensible architecture, but one that contradicts
[Transformation happens in the warehouse](#transformation-happens-in-the-warehouse)
and must therefore be chosen deliberately rather than drifted into.

### Kept out of the UI, deliberately

- **DBeaver's table designer.** Schema created by clicking exists only inside the
  database, not in git.
- **BigQuery's "Create table" and CSV upload.** Same problem — and dbt owns every
  table downstream of `raw` anyway.
- **Docker Desktop's Run button on the `postgres` image.** Produces a container
  with none of this project's configuration and no record of how it was made.

The general test: if it would have to be done twice, it belongs in a file.

### WSL setup

The repo lives on the Linux filesystem, so dbt and Docker file operations stay
fast.

- **Docker Desktop → Settings → Resources → WSL Integration → enable Ubuntu.**
  Without it, `docker` does not exist in the Ubuntu shell.
- **VS Code with the WSL extension**, so the editor runs inside Linux. Opening
  `\\wsl.localhost\...` from a Windows-side editor crosses the slow 9P bridge.
- **DBeaver runs on Windows** and connects to `localhost:5433`. Docker Desktop
  publishes the port to the Windows host, so no WSL-specific configuration is
  needed.

## Repo layout

```
docker-compose.yml   Local Postgres stack
requirements.txt     Direct Python dependencies
.env.example         Configuration contract — copy to .env and fill in

ingestion/           Python extractors and loaders
sql/ddl/             Raw landing-table DDL
dbt/                 dbt project — models, tests, macros
docker/              Dockerfiles (phase 2)
data/                Local raw API payloads (gitignored)
docs/                Notes, diagrams, data dictionary
```

### Why the compose file sits at the repo root

Compose interpolates `${VAR}` by reading a `.env` from the **project directory**,
which defaults to the directory holding the compose file. Move the compose file
into `docker/` and Compose starts looking for `docker/.env`, while the Python code
keeps reading the root `.env` — two config files that must agree, or one that
silently does not exist, leaving `${POSTGRES_PORT}` as an empty string.

At the root there is one `.env` and one source of truth, and `docker compose up -d`
needs no `-f` flag. `docker/` is reserved for Dockerfiles.

Corollary: the published port is `${POSTGRES_PORT}` rather than a literal, so a
port collision with another Postgres is a one-line `.env` change instead of a
compose-file edit.

## Troubleshooting

Collected while getting the environment running. Every one of these presented a
symptom that pointed somewhere other than its cause.

### First move: did the server actually see your connection?

```
docker compose logs postgres --since 2m | grep -i FATAL
```

A client-side error with **no matching server-side log** means you are not
talking to the server you think you are. Check this before investigating
credentials, drivers, or configuration — it collapses most of the cases below to
a single question.

### Two Docker engines can both publish the same port

Docker Desktop and a native `dockerd` inside WSL are separate engines with
separate network namespaces. Both can publish host port 5433 without either
reporting a conflict, and `docker ps` only ever shows the engine the current
context points at. Connections then land on whichever engine owns the port in
that namespace — not necessarily the container you just started.

```
docker context ls                  # which engine is the CLI talking to?
ps aux | grep dockerd              # is a second engine running?
sudo ss -ltnp | grep <port>        # who really owns the port?
sudo ps -o pid,ppid,args -p <pid>  # docker-proxy names its target container IP
```

`docker-proxy`'s command line is ground truth: it lists both the host port it
holds and the container it forwards to. This project uses Docker Desktop only;
the native engine is disabled with `systemctl disable docker docker.socket`.

### Postgres reports a missing role and a wrong password identically

Both produce `FATAL: password authentication failed for user "x"`. This is
deliberate — distinguishing them would let an attacker enumerate valid usernames.

The consequence is that connecting to the *wrong Postgres* is indistinguishable
from getting the password wrong on the right one. The server log's `DETAIL:` line
says which; the client is never told.

### `docker compose exec psql` does not validate passwords

The official image's `pg_hba.conf` trusts loopback inside the container:

```
host all all 127.0.0.1/32  trust
host all all ::1/128       trust
host all all all           scram-sha-256
```

So `psql` run inside the container connects regardless of the password. It proves
the server is reachable, not that a credential is correct. To test a credential,
connect from **outside** the container so the `scram-sha-256` rule applies.

The same trust rule is what lets you reset a forgotten password:

```
docker compose exec postgres psql -U <user> -d <db> \
  -c "ALTER USER <user> PASSWORD '<new>';"
```

### `POSTGRES_PASSWORD` is read only at `initdb`

It is consumed once, when the cluster is created on an empty volume. Editing
`.env` and restarting the container changes the container's environment and
nothing else — the cluster keeps the credential it was born with. Either recreate
the volume or use `ALTER USER`.

The same applies to `POSTGRES_USER` and `POSTGRES_DB`, and to everything in
`sql/ddl/` mounted at `/docker-entrypoint-initdb.d`.

### Volumes outlive containers, by design

`docker compose down` removes containers and networks but keeps named volumes.
Only `down -v` deletes the data. A "fresh start" that keeps the old volume
silently reuses the old cluster — including its credentials and schema.

Verify a cluster was genuinely created fresh:

```
docker compose logs postgres | grep -i "init process complete"
```

No match means Postgres reattached to an existing cluster and ignored the
environment entirely.

### Compose interpolation is not shell interpolation

```
docker compose config
```

prints the compose file with every `${VAR}` resolved — the fastest way to
separate "my compose file is wrong" from "my `.env` is not reaching it".

Note the two parsers differ. Compose's dotenv reader keeps `#` when it directly
follows a non-space character; `bash` sourcing the same file treats it as a
comment and truncates the value. A password containing `#` therefore works in
Docker and silently breaks in dbt, which reads its config from an exported
environment. Alphanumeric secrets avoid the whole class of problem.

## Open decisions

Recorded rather than guessed at:

1. **Replication mechanism, Postgres → BigQuery.** A Python loader using
   `google-cloud-bigquery`; or export to newline-delimited JSON / Parquet, stage
   in GCS, then `bq load`; or a tool such as `dlt`. Currently an unlabelled arrow
   on the diagram doing real work.
2. **BI tool.** This blueprint assumes **Looker Studio** — free, and connects
   directly to BigQuery. Enterprise **Looker** is a different product and would
   add a LookML modelling layer between `marts` and the dashboards.
3. **Incremental strategy.** A posting seen in ten crawls: one row or ten? Does
   dbt reprocess everything on every run? Cheap to ignore at this volume, and a
   core dbt concept worth learning deliberately.
4. **Skills extraction approach.** Dictionary matching, regex, or NLP.
5. **Analytical questions.** The marts should be designed backwards from the
   questions they answer. Those questions are not yet written down.

## Out of scope for phase 1

Designed for, not built:

- A second source. The multi-source shape is respected throughout, but only
  The Muse is implemented.
- Automated orchestration.
- CI, and any deployment beyond a local machine.
