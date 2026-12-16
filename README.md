# Editorial Analytics Pipeline

Daily ETL for a multi-outlet newsroom. Pulls GA4 traffic, joins it with CMS article metadata, classifies headline sentiment (PT-BR BERT), and fuzzy-matches messy bylines against HR payroll so reporting in SQL Server / Power BI can split staff vs. wire audience.

[Live demo](https://laurarauna.github.io/editorial-analytics-pipeline/) · Python 3.11+ · MIT

> **Note on scope:** The pipeline logic, SQL patterns, and production fixes come from a real media workflow I built and maintained (all hosts, property IDs, outlets, and employee names were removed or anonymized). The synthetic data generator and static demo dashboard were built with AI assistance so the repository runs end-to-end without credentials.

## Architecture & 8-Stage Pipeline

Runs twice a day to absorb late GA4 attribution. Every daily stage is idempotent: it deletes its target slice using SARGable range predicates (`>= day AND < day + 1`) and reinserts inside one transaction, so reruns after failures never duplicate rows.

Wave 1 runs stages 1–3 and 5–8 independently (via a thread pool on SQL Server; sequentially on SQLite). Wave 2 runs stage 4 (`join_ga4_cms`) after stages 1 and 3 succeed. Each run writes an atomic `logs/status/last_run.json` file for external monitoring.

| # | Stage | Target Table | Window | Rerun Strategy |
|---|---|---|---|---|
| 1 | `ga4_articles` | `raw_ga4_daily` | D-1 | SARGable day `DELETE` + `INSERT` |
| 2 | `ga4_home_cities` | `home_ga4_cities` | D-1 | `DELETE (day, property_id)` + `INSERT` |
| 3 | `cms_enrichment` | `processed_cms_daily` | D-1 | Chunked `DELETE WHERE id IN` (500/batch) + `INSERT` |
| 4 | `join_ga4_cms` | `processed_ga4_cms_daily` | D-1 | Temp table `#ids_ga4`, case-insensitive PK dedup `(id, date, author)` |
| 5 | `ga4_home_regions` | `home_ga4_regions` | D-1 | Single `IN_LIST` query + `DELETE (day, property_id)` + `INSERT` |
| 6 | `ga4_events` | `ga4_events_daily` | D-1 | Server-side `IN_LIST` (17 events) + pivot + `DELETE`/`INSERT` |
| 7 | `ga4_site_monthly` | `ga4_site_monthly` | MTD (`01..D-1`); prev. month on days 1–3 | `MERGE` / `UPSERT` on `(property_id, year_month)` |
| 8 | `ga4_videos_daily` | `ga4_videos_daily` | D-3..D-1 | `/embed/` canonicalization + range `DELETE` + `INSERT` |

## Key Production Fixes

| Area | Legacy (production pain) | Refactored |
|---|---|---|
| **GA4 quota** | Every pagination page fired an extra `run_report` request just to inspect `property_quota`, eating through daily tokens. | Reads `property_quota` inline via `return_property_quota=True` on the main request (~50% fewer API calls). |
| **GA4 filtering** | Regional ETL looped over 10 paths with separate requests; events ETL pulled all site events and filtered in Python. | Server-side `IN_LIST` filters (1 request per stage) on a shared GA4 client with exponential backoff. |
| **BERT sentiment** | Missing `model.eval()` left `Dropout(0.3)` active at inference (labels flipped between runs); tokenized every headline twice; `MAX_LEN = max + 7` could exceed 512; row-by-row `iterrows()`. | `model.eval()`, `torch.inference_mode()`, single-pass tokenization clamped to 512, mini-batches of 32 instead of `iterrows()`. |
| **HR author matching** | Messy CMS bylines (co-authors, emails, typos, glued names) were matched by re-normalizing and scanning the full HR roster on every row. | Pre-indexed `AuthorMatcher`: exact dict lookup first, token-subset check, then `rapidfuzz` (score ≥ 88, 6-point margin over runner-up, first name ≥ 85) with `lru_cache`. |
| **LLM byline splitting** | OpenAI client created on import; paid to re-split identical bylines; retry decorator caught `requests` exceptions (never raised by the SDK). | Lazy client, cached per unique byline, `max_tokens=256`, with a deterministic rule-based splitter as default and fallback. |
| **SQL & timezones** | `connect_db()` copy-pasted in 7 scripts; f-string date interpolation in the CMS query; naive `datetime.today()` drifted on UTC hosts. | Single `WarehouseDB` (`pyodbc` `fast_executemany` + SQLite), parameterized queries, `ZoneInfo("America/Sao_Paulo")`, and a 2×-run idempotency test. |
| **Orchestration** | `fluxo.py` spawned 8 sequential subprocesses, restarting Python and reloading clients/models every step. | Single-process DAG runner (`orchestrator.py`) with concurrent Wave 1 execution on SQL Server and atomic `last_run.json` output. |

## Design Decisions & Trade-offs

- **No Airflow or Dagster.** Eight daily jobs running 2×/day on one VM don't justify operating a scheduler, metadata DB, and workers. Cron + a ~350-line Python runner + an atomic JSON heartbeat is simpler to debug and keep running. I'd revisit only if other teams start depending on these tables or we need managed backfills and SLAs.
- **No dbt.** Transformations are small and tied to API extraction (17-event pivot, `/embed/` URL canonicalization, HR fuzzy matching). Reporting logic lives in [`sql/analytics_views.sql`](sql/analytics_views.sql).
- **DELETE + INSERT over MERGE for daily tables.** Daily partitions are small, so replacing the day atomically inside one transaction is straightforward and easy to verify. Only `ga4_site_monthly` uses `MERGE`, because GA4 user metrics (`totalUsers`, `newUsers`) are non-additive across days and must be re-queried month-to-date.
- **SQLite for the local demo, SQL Server in prod.** Nobody reviewing a portfolio repo wants to install SQL Server and ODBC Driver 18. `WarehouseDB` hides the dialect differences; Wave 1 concurrency is disabled on SQLite to avoid write locks.
- **Lexicon sentiment and rule-based splitting in the demo.** PyTorch + the fine-tuned BERT checkpoint and an OpenAI key are opt-in (`SENTIMENT_BACKEND=bert`, `OPENAI_API_KEY`). Keeping the core demo on the Python standard library lets `make demo` run with zero installs.

## Running the Local Demo

Runs on Python 3.11+ standard library only — no credentials, no `pip install`. Generates 45 days of synthetic newsroom data, runs all 8 stages into SQLite, and exports the static dashboard JSON.

```bash
make demo         # run 8-stage pipeline -> data/demo_editorial.db + docs/data/
make test         # run 17 tests (includes 2x end-to-end idempotency check)
make serve-demo   # serve docs/ on http://localhost:8080 (or open docs/index.html)
```

## Production Setup

```bash
cp .env.example .env          # set DB_BACKEND=sqlserver, ODBC creds, GA4 service account,
                              # and optionally SENTIMENT_BACKEND=bert, MODEL_PATH, OPENAI_API_KEY
# provision schema and BI views: sql/schema_sqlserver.sql -> sql/analytics_views.sql
pip install -e ".[prod]"
editorial-pipeline                      # default D-1 run
editorial-pipeline --date 2025-05-10    # rerun a specific date

# or run via Docker (multi-stage, non-root, ODBC Driver 18)
docker build -t editorial-analytics-pipeline .
docker run --rm --env-file .env editorial-analytics-pipeline
```
