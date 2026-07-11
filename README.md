# International Football Results — ELT Pipeline

**[Live dashboard →](https://football-elt-inter-e3qr2btjda6qkc2tc4espe.streamlit.app/)**

An end-to-end data engineering pipeline turning 150+ years of international football
results into a queryable star schema and an interactive dashboard — built to demonstrate
a realistic modern ELT stack, not just a script that makes a chart.

**Source data**: [Kaggle — International football results from 1872 to today](https://www.kaggle.com/datasets/martj42/international-football-results-from-1872-to-2017)
(49,505 matches, 47,886 goal events, 682 penalty shootouts, 336 teams).

## Architecture

```mermaid
flowchart LR
    A[Kaggle CSVs<br/>results / goalscorers / shootouts] -->|PySpark| B[Cleaned Parquet<br/>data/processed/]
    B -->|google-cloud-bigquery| C[(BigQuery raw dataset<br/>international_football_raw)]
    C -->|dbt staging| D[Staging views<br/>stg_results, stg_goalscorers, stg_shootouts]
    D -->|dbt intermediate| E[int_team_matches<br/>unpivoted: 1 row per team per match]
    D --> F
    E -->|dbt marts| F[(BigQuery marts dataset<br/>international_football_dbt)]
    F --> G[dim_team / dim_tournament / dim_venue<br/>fact_match_results / fact_team_match / fact_shootouts]
    G -->|google-cloud-bigquery| H[Streamlit dashboard]
    H -->|Streamlit Community Cloud| I[Public URL]
```

**Why this shape:** PySpark does the cleaning/typing/deduping (the step that would matter
at 47M rows, not just 47K), raw data lands in BigQuery untouched (the "L" in ELT), and all
business logic — renaming, the team/match unpivot, the star schema, the tests — lives in
dbt where it's version-controlled, testable, and has a lineage graph. The dashboard never
computes business logic itself; it only queries already-correct marts.

## Tech stack & why

| Layer | Tool | Why |
|---|---|---|
| Cleaning/ingestion | **PySpark** (local) | Explicit schemas, dedup, and a hashed surrogate key — the same operations you'd run at real scale, just on a `local[*]` session instead of a cluster |
| Warehouse | **BigQuery Sandbox** | Free, no credit card, and it's the actual warehouse tech DE job postings ask for — not a stand-in like SQLite |
| Transformation | **dbt Core (dbt-bigquery)** | Version-controlled SQL, built-in testing, auto-generated lineage — the industry-standard transformation layer |
| Dashboard | **Streamlit** | Fast to build, deploys straight from a GitHub repo with no separate backend to host |
| Orchestration (local) | **python-dotenv + shell env vars** | One `.env` file feeds ingestion scripts, dbt (`profiles.yml` via `env_var()`), and mirrors the pattern Streamlit Cloud's Secrets manager uses in production |

## Data model

The source data is one row per match with `home_team`/`away_team` columns, which makes
team-level questions (win %, head-to-head, home advantage) awkward — every query needs a
self-join or a `UNION ALL`. `int_team_matches` unpivots each match into two rows (one per
team's perspective: `team`, `opponent`, `goals_for`, `goals_against`, `is_home`, `result`),
so every downstream team-level query is a straight `GROUP BY`.

**Star schema** (`international_football_dbt` dataset):

- `dim_team` — 336 teams, natural key (team name — a surrogate int key would add a join hop for no benefit at this cardinality)
- `dim_tournament` — 200 raw tournament names bucketed into 5 categories (World Cup, World Cup Qualifier, Friendly, Other Qualifier, Cup / Championship) via pattern matching, since hand-maintaining a lookup table for 200+ ad hoc competition names isn't worth it
- `dim_venue` — distinct (city, country) pairs, keyed by an MD5 hash
- `fact_match_results` — grain = 1 row per match (49,505 rows)
- `fact_team_match` — grain = 1 row per team per match (99,010 rows), the materialized mart version of `int_team_matches`
- `fact_shootouts` — grain = 1 row per team per penalty shootout

**37 dbt tests** across the project: `not_null`/`unique` on all keys, `accepted_values` on
`result` / `result_type` / `tournament_category`, and `relationships` tests tying every
fact table back to `dim_team`. All passing.

## Dashboard

Six pages, all querying the marts directly (no business logic in the dashboard layer):

1. **Home Advantage Over Time** — home win % by decade, split by neutral vs. non-neutral venue
2. **Team Rankings** — win % / goal difference, filterable by date range and competition type
3. **Head-to-Head Explorer** — full match history between any two teams, filterable by competition type
4. **Goals Per Match Trend** — has scoring declined since the sport's high-scoring early decades?
5. **World Cup vs Friendlies** — do high-stakes matches actually play differently than exhibitions?
6. **Shootout Records** — best/worst penalty-shootout nations, filterable by competition type

## Screenshots

![Home Advantage Over Time](docs/screenshots/home_advantage.png)
![Team Rankings](docs/screenshots/team_rankings.png)
![Head-to-Head Explorer](docs/screenshots/head_to_head.png)
![Goals Per Match Trend](docs/screenshots/goals_per_match.png)
![World Cup vs Friendlies](docs/screenshots/world_cup_vs_friendlies.png)
![Shootout Records](docs/screenshots/shootout_records.png)

## Known data quality issues (found and handled, not swept under the rug)

- **The natural key isn't unique.** `(date, home_team, away_team)` looks like it should
  identify a match, but the source data has same-day doubleheaders (e.g. Tahiti vs. New
  Caledonia, 1974-02-17, played twice with different scores). `match_id` is instead a SHA-256
  hash of the full row.
- **One shootout has no matching result row.** A 2011 Saare County vs. Åland Islands
  shootout appears in `shootouts.csv` but not `results.csv` — a known gap in the upstream
  dataset. It's excluded rather than silently left with a null `match_id`.
- **`goalscorers.minute` contains literal `"NA"` strings**, not proper nulls — cast explicitly
  in the PySpark cleaning step.
- **Team Rankings is not opponent-strength-adjusted.** Small nations that mostly play similarly
  small regional opponents (e.g. Jersey, Guernsey) can rank above traditional football powers
  by raw win %. The competition-type filter mitigates this (filtering to World Cup/Qualifier
  surfaces Germany, Brazil, Netherlands as expected) but a true Elo-style rating isn't
  implemented.
- **BigQuery Sandbox datasets can expire after 60 days of inactivity** unless a billing account
  is later attached — expected behavior of the free tier, not a bug.

## Running it locally

```bash
git clone https://github.com/kylehe1107/football-elt-inter.git
cd football-elt-inter
python3 -m venv .venv && source .venv/bin/activate
pip install -r ingestion/requirements.txt -r dbt/requirements.txt -r dashboard/requirements.txt

# 1. Download the Kaggle dataset into data/raw/ (results.csv, goalscorers.csv, shootouts.csv)

# 2. Set up a GCP project with BigQuery Sandbox enabled + a service account
#    (BigQuery Data Editor + BigQuery Job User roles), then create a .env file:
#      GOOGLE_APPLICATION_CREDENTIALS=/absolute/path/to/key.json
#      GCP_PROJECT_ID=your-project-id
#      BQ_RAW_DATASET=international_football_raw
#      BQ_DBT_DATASET=international_football_dbt

# 3. Clean + load
python ingestion/spark_clean.py
python ingestion/load_to_bigquery.py

# 4. Transform
set -a; source .env; set +a
dbt build --project-dir dbt/football_elt   # profiles.yml goes in ~/.dbt/

# 5. Dashboard — create .streamlit/secrets.toml with your service account
#    fields under [gcp_service_account] plus a [bigquery] project_id/dataset block
streamlit run dashboard/app.py
```

## Possible future work

- Live data via the football-data.org API (recent results, current standings) landing in
  a separate raw table, refreshed on a schedule via GitHub Actions — scoped out of this
  build to keep the core pipeline tight, but the raw/staging/mart pattern here extends
  cleanly to a second, incrementally-updated source without touching the historical star
  schema.
- Opponent-strength-adjusted team ratings (Elo or similar) instead of raw win %.
