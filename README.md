# International Football Results ELT Pipeline

[Live dashboard](https://football-elt-inter-e3qr2btjda6qkc2tc4espe.streamlit.app/)

An end to end data pipeline that turns 150+ years of international football results into a queryable star schema and an interactive dashboard. The goal was to build something that looks like a real ELT stack, not just a script that spits out a chart.

Source data: [Kaggle, International football results from 1872 to today](https://www.kaggle.com/datasets/martj42/international-football-results-from-1872-to-2017). 49,505 matches, 47,886 goal events, 682 penalty shootouts, 336 teams.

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

Why it's laid out this way: PySpark handles the cleaning, typing, and deduping. That's the step that would actually matter at 47 million rows instead of 47 thousand. Raw data lands in BigQuery untouched, which is the "L" in ELT. All the business logic (renaming columns, the team/match unpivot, the star schema, the tests) lives in dbt where it's version controlled, testable, and has a lineage graph attached to it. The dashboard doesn't compute anything itself, it just queries marts that are already correct.

## Tech stack and why

| Layer | Tool | Why |
|---|---|---|
| Cleaning/ingestion | PySpark (local) | Explicit schemas, dedup logic, and a hashed surrogate key. Same operations you'd run at real scale, just on a `local[*]` session instead of a cluster |
| Warehouse | BigQuery Sandbox | Free, no credit card, and it's the actual warehouse tech that shows up in DE job postings, not a stand in like SQLite |
| Transformation | dbt Core (dbt-bigquery) | Version controlled SQL, built in testing, auto generated lineage. This is the standard transformation layer in the industry right now |
| Dashboard | Streamlit | Fast to build and deploys straight from a GitHub repo with no backend to stand up separately |
| Local orchestration | python-dotenv + shell env vars | One `.env` file feeds the ingestion scripts and dbt (`profiles.yml` via `env_var()`). Mirrors the same pattern Streamlit Cloud's secrets manager uses once it's deployed |

## Data model

The source data is one row per match with `home_team`/`away_team` columns, which makes team level questions (win %, head to head, home advantage) awkward, since every query would need a self join or a `UNION ALL`. `int_team_matches` unpivots each match into two rows, one per team's perspective (`team`, `opponent`, `goals_for`, `goals_against`, `is_home`, `result`), so every team level query downstream is just a `GROUP BY`.

Star schema, in the `international_football_dbt` dataset:

- `dim_team`: 336 teams, keyed by team name. A surrogate integer key would just add a join hop for no real benefit at this cardinality.
- `dim_tournament`: 200 raw tournament names bucketed into 5 categories (World Cup, World Cup Qualifier, Friendly, Other Qualifier, Cup / Championship) using pattern matching. Hand maintaining a lookup table for 200+ ad hoc competition names wasn't worth it.
- `dim_venue`: distinct (city, country) pairs, keyed by an MD5 hash.
- `fact_match_results`: grain is one row per match, 49,505 rows.
- `fact_team_match`: grain is one row per team per match, 99,010 rows. This is the materialized mart version of `int_team_matches`.
- `fact_shootouts`: grain is one row per team per penalty shootout.

37 dbt tests across the project: not_null and unique on all keys, accepted_values on `result`, `result_type`, and `tournament_category`, plus relationships tests tying every fact table back to `dim_team`. All passing.

## Dashboard

Six pages, all querying the marts directly. No business logic sits in the dashboard layer.

1. Home Advantage Over Time: home win % by decade, split by neutral vs. non-neutral venue
2. Team Rankings: win % and goal difference, filterable by date range and competition type
3. Head-to-Head Explorer: full match history between any two teams, filterable by competition type
4. Goals Per Match Trend: has scoring declined since the sport's high scoring early decades?
5. World Cup vs Friendlies: do high stakes matches actually play differently than exhibitions?
6. Shootout Records: best and worst penalty shootout nations, filterable by competition type

## Screenshots

![Home Advantage Over Time](docs/screenshots/home_advantage.png)
![Team Rankings](docs/screenshots/team_rankings.png)
![Head-to-Head Explorer](docs/screenshots/head_to_head.png)
![Goals Per Match Trend](docs/screenshots/goals_per_match.png)
![World Cup vs Friendlies](docs/screenshots/world_cup_vs_friendlies.png)
![Shootout Records](docs/screenshots/shootout_records.png)

## Data quality issues I found and dealt with

- The natural key isn't unique. `(date, home_team, away_team)` looks like it should identify a match, but the source data has same day doubleheaders (Tahiti vs. New Caledonia on 1974-02-17 played twice with different scores, for example). `match_id` is a SHA-256 hash of the full row instead.
- One shootout has no matching result row. A 2011 Saare County vs. Åland Islands shootout shows up in `shootouts.csv` but not `results.csv`, a known gap in the upstream dataset. It gets excluded rather than silently left with a null `match_id`.
- `goalscorers.minute` contains literal `"NA"` strings instead of proper nulls. Cast explicitly in the PySpark cleaning step.
- Team Rankings isn't opponent strength adjusted. Small nations that mostly play similarly small regional opponents (Jersey, Guernsey) can rank above traditional football powers by raw win %. The competition type filter mitigates this (narrowing to World Cup/Qualifier surfaces Germany, Brazil, Netherlands like you'd expect) but there's no real Elo style rating built in.
- BigQuery Sandbox datasets can expire after 60 days of inactivity unless a billing account gets attached later. Expected behavior of the free tier, not a bug in this project.

## Running it locally

```bash
git clone https://github.com/kylehe1107/football-elt-inter.git
cd football-elt-inter
python3 -m venv .venv && source .venv/bin/activate
pip install -r ingestion/requirements.txt -r dbt/requirements.txt -r dashboard/requirements.txt

# 1. Download the Kaggle dataset into data/raw/ (results.csv, goalscorers.csv, shootouts.csv)

# 2. Set up a GCP project with BigQuery Sandbox enabled and a service account
#    (BigQuery Data Editor + BigQuery Job User roles), then create a .env file:
#      GOOGLE_APPLICATION_CREDENTIALS=/absolute/path/to/key.json
#      GCP_PROJECT_ID=your-project-id
#      BQ_RAW_DATASET=international_football_raw
#      BQ_DBT_DATASET=international_football_dbt

# 3. Clean and load
python ingestion/spark_clean.py
python ingestion/load_to_bigquery.py

# 4. Transform
set -a; source .env; set +a
dbt build --project-dir dbt/football_elt   # profiles.yml goes in ~/.dbt/

# 5. Dashboard: create .streamlit/secrets.toml with your service account
#    fields under [gcp_service_account] plus a [bigquery] project_id/dataset block
streamlit run dashboard/app.py
```

## Possible future work

- Live data via the football-data.org API (recent results, current standings) landing in its own raw table, refreshed on a schedule with GitHub Actions. Scoped out of this build to keep the core pipeline tight, but the raw/staging/mart pattern extends cleanly to a second, incrementally updated source without touching the historical star schema.
- Opponent strength adjusted team ratings (Elo or similar) instead of raw win %.
