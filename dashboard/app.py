import plotly.express as px
import streamlit as st

from db import dataset, run_query

st.set_page_config(page_title="International Football Results", page_icon="⚽", layout="wide")

DS = dataset()

PAGES = [
    "Home Advantage",
    "Team Rankings",
    "Head-to-Head Explorer",
    "Goals Per Match Trend",
    "World Cup vs Friendlies",
    "Shootout Records",
]

st.sidebar.title("⚽ International Football")
st.sidebar.caption("47K+ matches, 1872–present · Kaggle -> PySpark -> BigQuery -> dbt -> Streamlit")
page = st.sidebar.radio("View", PAGES)


@st.cache_data(ttl=3600)
def get_team_list():
    df = run_query(f"select team_name from `{DS}.dim_team` order by team_name")
    return df["team_name"].tolist()


# ---------------------------------------------------------------------------
if page == "Home Advantage":
    st.title("Home Advantage Over Time")
    st.caption(
        "Win rate for the listed home team, split by whether the match was played "
        "at a neutral venue. If home advantage is real, the neutral-venue line should "
        "sit much closer to 50%."
    )

    df = run_query(f"""
        select
            decade,
            is_neutral_venue,
            count(*) as matches,
            round(avg(case when result_type = 'home_win' then 1.0 else 0 end) * 100, 1) as home_win_pct,
            round(avg(case when result_type = 'draw' then 1.0 else 0 end) * 100, 1) as draw_pct,
            round(avg(case when result_type = 'away_win' then 1.0 else 0 end) * 100, 1) as away_win_pct
        from `{DS}.fact_match_results`
        where decade >= 1900
        group by decade, is_neutral_venue
        order by decade
    """)
    df["venue"] = df["is_neutral_venue"].map({True: "Neutral venue", False: "Home team's venue"})

    fig = px.line(
        df, x="decade", y="home_win_pct", color="venue", markers=True,
        labels={"decade": "Decade", "home_win_pct": "Home Win %", "venue": ""},
        title="Home Win % by Decade",
    )
    fig.add_hline(y=50, line_dash="dot", annotation_text="50% (no advantage)")
    st.plotly_chart(fig, use_container_width=True)

    with st.expander("Underlying data"):
        st.dataframe(df.drop(columns="venue"), use_container_width=True)

# ---------------------------------------------------------------------------
elif page == "Team Rankings":
    st.title("Team Rankings")

    year_bounds = run_query(f"""
        select min(extract(year from match_date)) as min_year,
               max(extract(year from match_date)) as max_year
        from `{DS}.fact_team_match`
    """).iloc[0]

    all_categories = run_query(f"select distinct tournament_category from `{DS}.dim_tournament`")[
        "tournament_category"
    ].sort_values().tolist()
    selected_categories = st.multiselect(
        "Filter by competition type", all_categories, default=all_categories
    )

    year_range = st.slider(
        "Date range — narrow this for a 'recent form' ranking instead of all-time",
        int(year_bounds["min_year"]), int(year_bounds["max_year"]),
        (int(year_bounds["min_year"]), int(year_bounds["max_year"])),
    )
    min_matches = st.slider("Minimum matches played (filters out one-off teams)", 5, 200, 50)

    if not selected_categories:
        st.info("Pick at least one competition type.")
        df = None
    else:
        df = run_query(
            f"""
            select
                m.team,
                count(*) as matches,
                round(avg(case when m.result = 'win' then 1.0 else 0 end) * 100, 1) as win_pct,
                round(avg(m.goal_difference), 2) as avg_goal_diff,
                sum(m.goals_for) as goals_for,
                sum(m.goals_against) as goals_against
            from `{DS}.fact_team_match` m
            join `{DS}.dim_tournament` t on m.tournament = t.tournament_name
            where extract(year from m.match_date) between {year_range[0]} and {year_range[1]}
              and t.tournament_category in unnest(@categories)
            group by m.team
            having count(*) >= {min_matches}
            order by win_pct desc
            limit 25
            """,
            params=(("categories", "STRING", tuple(selected_categories)),),
        )
    if df is not None:
        st.dataframe(df, use_container_width=True, hide_index=True)

        fig = px.bar(
            df.head(15), x="team", y="win_pct",
            labels={"team": "", "win_pct": "Win %"},
            title=f"Top 15 by Win % ({year_range[0]}–{year_range[1]}, min {min_matches} matches)",
        )
        st.plotly_chart(fig, use_container_width=True)

# ---------------------------------------------------------------------------
elif page == "Head-to-Head Explorer":
    st.title("Head-to-Head Explorer")

    teams = get_team_list()
    col1, col2 = st.columns(2)
    team_a = col1.selectbox("Team A", teams, index=teams.index("Brazil") if "Brazil" in teams else 0)
    team_b = col2.selectbox("Team B", teams, index=teams.index("Argentina") if "Argentina" in teams else 1)

    if team_a == team_b:
        st.warning("Pick two different teams.")
    else:
        df = run_query(
            f"""
            select m.match_date, m.home_team, m.away_team, m.home_score, m.away_score,
                   m.tournament, t.tournament_category, v.city, v.country
            from `{DS}.fact_match_results` m
            join `{DS}.dim_venue` v on m.venue_key = v.venue_key
            join `{DS}.dim_tournament` t on m.tournament = t.tournament_name
            where (m.home_team = @team_a and m.away_team = @team_b)
               or (m.home_team = @team_b and m.away_team = @team_a)
            order by m.match_date
            """,
            params=(
                ("team_a", "STRING", team_a),
                ("team_b", "STRING", team_b),
            ),
        )

        if df.empty:
            st.info(f"{team_a} and {team_b} have never played each other.")
        else:
            categories = sorted(df["tournament_category"].unique())
            selected_categories = st.multiselect(
                "Filter by competition type", categories, default=categories
            )
            df = df[df["tournament_category"].isin(selected_categories)]

            if df.empty:
                st.info("No matches for the selected competition type(s).")
            else:
                a_wins = ((df["home_team"] == team_a) & (df["home_score"] > df["away_score"])).sum() + \
                         ((df["away_team"] == team_a) & (df["away_score"] > df["home_score"])).sum()
                b_wins = ((df["home_team"] == team_b) & (df["home_score"] > df["away_score"])).sum() + \
                         ((df["away_team"] == team_b) & (df["away_score"] > df["home_score"])).sum()
                draws = (df["home_score"] == df["away_score"]).sum()

                c1, c2, c3, c4 = st.columns(4)
                c1.metric(f"{team_a} wins", int(a_wins))
                c2.metric(f"{team_b} wins", int(b_wins))
                c3.metric("Draws", int(draws))
                c4.metric("Total matches", len(df))

                st.dataframe(df, use_container_width=True, hide_index=True)

# ---------------------------------------------------------------------------
elif page == "Goals Per Match Trend":
    st.title("Goals Per Match: Is Scoring Declining?")

    df = run_query(f"""
        select decade, round(avg(total_goals), 2) as avg_goals_per_match, count(*) as matches
        from `{DS}.fact_match_results`
        where decade >= 1900
        group by decade
        order by decade
    """)
    fig = px.line(
        df, x="decade", y="avg_goals_per_match", markers=True,
        labels={"decade": "Decade", "avg_goals_per_match": "Avg Goals / Match"},
        title="Average Goals per Match by Decade",
    )
    st.plotly_chart(fig, use_container_width=True)
    with st.expander("Underlying data"):
        st.dataframe(df, use_container_width=True)

# ---------------------------------------------------------------------------
elif page == "World Cup vs Friendlies":
    st.title("World Cup vs Friendlies: Competitive Intensity")
    st.caption("Do high-stakes matches actually play differently than exhibition friendlies?")

    df = run_query(f"""
        select
            t.tournament_category,
            count(*) as matches,
            round(avg(m.total_goals), 2) as avg_goals_per_match,
            round(avg(m.goal_difference), 2) as avg_goal_diff,
            round(avg(case when m.result_type = 'draw' then 1.0 else 0 end) * 100, 1) as draw_pct
        from `{DS}.fact_match_results` m
        join `{DS}.dim_tournament` t on m.tournament = t.tournament_name
        group by t.tournament_category
        order by matches desc
    """)
    st.dataframe(df, use_container_width=True, hide_index=True)

    fig = px.bar(
        df, x="tournament_category", y="draw_pct",
        labels={"tournament_category": "", "draw_pct": "Draw %"},
        title="Draw Rate by Competition Type",
    )
    st.plotly_chart(fig, use_container_width=True)

# ---------------------------------------------------------------------------
elif page == "Shootout Records":
    st.title("Penalty Shootout Records")

    # fact_shootouts has no tournament of its own (the source shootouts.csv
    # never carried one) — join back to fact_match_results via match_id to
    # get it.
    raw = run_query(f"""
        select s.team, s.is_winner, t.tournament_category
        from `{DS}.fact_shootouts` s
        join `{DS}.fact_match_results` m on s.match_id = m.match_id
        join `{DS}.dim_tournament` t on m.tournament = t.tournament_name
    """)

    categories = sorted(raw["tournament_category"].unique())
    selected_categories = st.multiselect(
        "Filter by competition type", categories, default=categories
    )
    min_shootouts = st.slider("Minimum shootouts played", 1, 10, 3)

    filtered = raw[raw["tournament_category"].isin(selected_categories)]
    df = (
        filtered.groupby("team")
        .agg(shootouts_played=("is_winner", "size"), shootouts_won=("is_winner", "sum"))
        .reset_index()
    )
    df["win_pct"] = (df["shootouts_won"] / df["shootouts_played"] * 100).round(1)
    df = df[df["shootouts_played"] >= min_shootouts].sort_values("win_pct", ascending=False)

    if df.empty:
        st.info("No teams meet the selected filters.")
    else:
        col1, col2 = st.columns(2)
        with col1:
            st.subheader("Best")
            st.dataframe(df.head(10), use_container_width=True, hide_index=True)
        with col2:
            st.subheader("Worst")
            st.dataframe(df.tail(10).sort_values("win_pct"), use_container_width=True, hide_index=True)
