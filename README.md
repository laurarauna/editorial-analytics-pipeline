# Editorial Analytics Pipeline

> **Idempotent 8-stage Data Engineering pipeline** unifying **Google Analytics 4 (GA4)** audience telemetry, **CMS** editorial metadata, **NLP sentiment analysis (BERT PT-BR)**, and **HR payroll fuzzy author resolution** — complete with a **zero-credential synthetic demo** and an **interactive Newsroom Intelligence Dashboard**.

[![Live Demo](https://img.shields.io/badge/Live%20Demo-Interactive%20Dashboard-b84a27?style=flat-square)](https://laurarauna.github.io/editorial-analytics-pipeline/)
[![CI](https://img.shields.io/badge/CI-GitHub%20Actions-20456c?style=flat-square)](#)
[![Python](https://img.shields.io/badge/Python-3.11%2B-176b63?style=flat-square)](#)
[![License: MIT](https://img.shields.io/badge/License-MIT-5c6675?style=flat-square)](#)

---

## Business Problem & Analytical Value

In multi-outlet digital newsrooms, answering executive editorial questions — *"Which beats drive paid subscriptions?"*, *"Do negative headlines spike clicks while positive/service stories deepen reading time and scroll completion?"*, *"What share of audience is produced by our own newsroom vs. external wire agencies?"*, *"How much traffic comes from long-tail evergreens and embedded video players?"* — requires unifying **four disconnected data domains**:

1. **Google Analytics 4 Data API (`v1beta`)** — article-level daily traffic, multi-outlet homepage geography, regional portal pages, 17 interaction & conversion events, deduplicated Month-to-Date (MTD) KPIs, and daily video playback.
2. **Editorial CMS** — headlines, publication timestamps, section routing, and raw author bylines (often messy, containing co-authorships, inline emails, typos, and glued names).
3. **HR Payroll Roster** — active newsroom staff directory used to validate internal authorship accurately.
4. **NLP & LLM Enrichment** — Portuguese BERT (`neuralmind/bert-base-portuguese-cased`) headline sentiment classification and optional OpenAI-assisted multi-author extraction.

> **Privacy & Portfolio Anonymization:** This repository is a sanitized, refactored, and optimized portfolio edition inspired by a real-world production media pipeline. Zero proprietary hosts, property IDs, credentials, outlets, or employee names are exposed. The `--demo` mode runs end-to-end on a fictional Brazilian media group (**Horizonte Media Group**) using deterministic synthetic data.

---

## Architecture (Idempotent DAG)

Designed to run **multiple times per day (e.g., 2×/day)** to absorb GA4 attribution latency and recover cleanly from failures without ever creating duplicate rows:

```mermaid
flowchart LR
    subgraph W1["Wave 1 · Independent Stages (Parallelizable)"]
        S1["1. ga4_articles<br/>raw_ga4_daily"]
        S2["2. ga4_home_cities<br/>home_ga4_cities"]
        S3["3. cms_enrichment<br/>NLP + HR Fuzzy Match"]
        S5["5. ga4_home_regions<br/>1x IN_LIST GA4"]
        S6["6. ga4_events<br/>Server-side pivot"]
        S7["7. ga4_site_monthly<br/>MTD + MERGE"]
        S8["8. ga4_videos_daily<br/>/embed/ canonical"]
    end

    subgraph W2["Wave 2 · Filtered Join"]
        S4["4. join_ga4_cms<br/>Temp Table #ids_ga4<br/>processed_ga4_cms_daily"]
    end

    subgraph OUT["Analytics & Observability"]
        BI["SQL Views / Power BI<br/>sql/analytics_views.sql"]
        OBS["StatusReporter JSON<br/>logs/status/last_run.json"]
        UI["Interactive Dashboard<br/>docs/index.html"]
    end

    S1 --> S4
    S3 --> S4
    S2 & S4 & S5 & S6 & S7 & S8 --> BI
    S4 & S6 & S7 & S8 --> UI
    W1 & W2 --> OBS
```

### The 8 ETL Stages

| Stage | Module | Target Table | Default Window | Idempotency Strategy |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `ga4_articles.py` | `raw_ga4_daily` | `D-1` | SARGable day `DELETE` + atomic bulk `INSERT` |
| 2 | `ga4_home_cities.py` | `home_ga4_cities` | `D-1` | `DELETE (day, property_id)` + atomic bulk `INSERT` |
| 3 | `cms_enrichment.py` | `processed_cms_daily` | `D-1` | Chunked `DELETE WHERE id IN (...)` (500/batch) + `INSERT` |
| 4 | `join_ga4_cms.py` | `processed_ga4_cms_daily` | `D-1` | Temp table `#ids_ga4` + case-insensitive PK dedup + `DELETE`/`INSERT` |
| 5 | `ga4_home_regions.py` | `home_ga4_regions` | `D-1` | Single `IN_LIST` GA4 query + `DELETE (day, property_id)` + `INSERT` |
| 6 | `ga4_events.py` | `ga4_events_daily` | `D-1` | Server-side `IN_LIST` + 17-event pivot + `DELETE`/`INSERT` |
| 7 | `ga4_site_monthly.py` | `ga4_site_monthly` | MTD (`01..D-1`) + prev. month on days 1–3 | `MERGE` / `UPSERT` on `(property_id, year_month)` |
| 8 | `ga4_videos_daily.py` | `ga4_videos_daily` | `D-3..D-1` (monthly chunk backfill) | `/embed/` canonicalization + range `DELETE` + `INSERT` |

---

## Key Engineering Optimizations

| Area | Legacy Pattern | Refactored Optimization | Engineering Impact |
| :--- | :--- | :--- | :--- |
| **GA4 Quota Calls** | Fired an extra report request on every pagination page solely to read `property_quota` | Reads `property_quota` inline via `return_property_quota=True` on the primary request | **~50% fewer GA4 API calls** |
| **GA4 Server-Side Filtering** | Downloaded all site events and filtered in Python; ran N separate API loops for regional pages | Pushed `IN_LIST` dimension filters to GA4 server-side and reused a single client instance | **−80% to −90% quota & payload size** |
| **BERT NLP Inference** | Missing `model.eval()` (left `Dropout(0.3)` active!), `batch_size=1` via `iterrows()`, uncapped `max_length` | `model.eval()`, `torch.inference_mode()`, mini-batch inference (`batch_size=32`), 512-token cap | **Deterministic outputs & 5–15× faster on CPU** |
| **HR Fuzzy Matching** | Re-normalized and tokenized the full HR roster inside an O(N×M) per-row loop | Pre-indexed `AuthorMatcher` with O(1) exact hash lookup, `lru_cache`, and `rapidfuzz` | **Orders-of-magnitude speedup** |
| **LLM Author Extraction** | Client initialized on import, uncached duplicate bylines, wrong retry exception type | Lazy client init, deduplication cache per unique byline, `max_tokens=256`, deterministic rule fallback | **Lower API spend & offline resilience** |
| **SQL & Portability** | Duplicated `connect_db()` in 7 scripts, f-string date interpolation, naive `datetime.today()` | Unified `WarehouseDB` (SQL Server `fast_executemany` + SQLite demo), 100% parameterized queries, `ZoneInfo` | **Zero SQLi surface & 1-command local demo** |
| **Orchestration** | 8 sequential subprocess calls restarting Python and reloading models each step | DAG-aware orchestrator (`orchestrator.py`) with concurrent Wave 1 execution + atomic `StatusReporter` | **Faster end-to-end SLA & rich JSON telemetry** |

---

## 1-Command Interactive Demo

Zero GA4, SQL Server, or OpenAI credentials are required to run the entire 8-stage pipeline locally (the core demo even runs on pure Python 3.11+ standard library without downloading PyTorch):

```bash
# 1. Run all 8 ETL stages across 45 days of synthetic newsroom data,
#    populate the local SQLite warehouse, and export dashboard JSON:
make demo

# 2. Launch the local preview server for the Interactive Dashboard:
make serve-demo
# Open http://localhost:8080 (or open docs/index.html directly)

# 3. Run the automated test suite (includes 2x end-to-end idempotency proof):
make test
```

### Analytical Capabilities Showcased in the Dashboard ([Live Demo](https://laurarauna.github.io/editorial-analytics-pipeline/))

1. **Executive Overview & Deduplicated Monthly KPIs:** Interactive daily traffic series (*Internal vs. Wire*, *Positive vs. Negative*, *Engagement & Scroll*, 15d/30d/45d windows) plus Month-to-Date tables preserving non-additive metrics (`totalUsers`, `newUsers`, `pageviews_per_user`).
2. **Headline Sentiment × Engagement & Long-Tail Cohorts:** Demonstrates how negative headlines drive sharper initial spikes while positive/service journalism drives deeper engagement time, higher scroll completion, and stronger subscription click rates — alongside age-cohort analysis (*Breaking 0–1d* through *Evergreen 31+d*).
3. **Newsroom Attribution, HR Fuzzy Matching & Article Explorer:** Fair fractional credit for co-authored pieces (`views / author_count`), HR payroll match badges with similarity scores, and a searchable/filterable article explorer.
4. **Audio Funnel, Conversion Events & Video Canonicalization:** Article audio player completion funnel (`play → pause → ended`), subscription CTA breakdown by placement, `/embed/` vs. direct video playback split, and automated generic-title recovery.
5. **Multi-Outlet Geography & Regional Portals:** Cross-outlet traffic comparison, top cities ranking, and regional landing page performance.
6. **Pipeline DAG & Observability:** Live run telemetry loaded straight from `logs/status/last_run.json`, warehouse row counts across all 8 tables, and engineering optimization highlights.

---

## Production Deployment (SQL Server + GA4 + BERT)

1. Copy `.env.example` to `.env` and configure `DB_BACKEND=sqlserver`, ODBC Driver 18 credentials, `GOOGLE_APPLICATION_CREDENTIALS`, and optionally `SENTIMENT_BACKEND=bert` + `MODEL_PATH` and `OPENAI_API_KEY`.
2. Provision production tables and analytical BI views via [sql/schema_sqlserver.sql](sql/schema_sqlserver.sql) and [sql/analytics_views.sql](sql/analytics_views.sql).
3. Run via Python or Docker:

```bash
# Install full production extras (GA4, pyodbc, rapidfuzz, OpenAI, PyTorch CPU, Transformers)
pip install -e ".[prod]"

# Daily production run (D-1)
editorial-pipeline

# Or run via optimized multi-stage non-root Docker image (ODBC Driver 18)
docker build -t editorial-analytics-pipeline .
docker run --rm --env-file .env editorial-analytics-pipeline
```

---

## Repository Structure

```text
├── docs/                          # GitHub Pages interactive demo dashboard
│   ├── index.html                 # 6 analytical views + filters + pipeline monitor
│   ├── styles.css                 # Editorial paper-and-ink design system (zero external CDNs)
│   ├── app.js                     # Interactive SVG charts, tooltips, and client-side filtering
│   └── data/dashboard_data.json   # Real output exported from the 45-day demo warehouse run
├── sql/
│   ├── schema_sqlserver.sql       # Production SQL Server DDL with clustered PKs & indexes
│   └── analytics_views.sql        # Ready-to-use analytical SQL views for Power BI / Metabase
├── src/editorial_pipeline/
│   ├── config.py                  # Typed environment-driven configuration
│   ├── db.py                      # Unified DB adapter (SQL Server pyodbc + SQLite local/demo)
│   ├── ga4_client.py              # Optimized GA4 client (inline quota + server-side IN_LIST)
│   ├── observability.py           # Atomic JSON StatusReporter + crash handlers
│   ├── orchestrator.py            # DAG-aware runner + --demo CLI
│   ├── enrichment/                # Sentiment (batched eval BERT + Lexicon) & Authors (HR Fuzzy + LLM)
│   ├── etl/                       # All 8 idempotent ETL stages
│   └── demo/                      # Deterministic synthetic generator & SQL-to-JSON exporter
├── tests/                         # Unit tests + end-to-end 2x idempotency test suite
├── Dockerfile                     # Multi-stage production container (ODBC 18, non-root user)
├── Makefile                       # Shortcuts: make demo, make test, make serve-demo
└── .github/workflows/ci.yml       # Automated GitHub Actions CI
```
