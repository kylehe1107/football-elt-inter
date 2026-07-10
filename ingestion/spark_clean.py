"""
Clean and validate the raw Kaggle "International football results" CSVs
with PySpark, then write typed Parquet to data/processed/ for loading
into BigQuery.

Why PySpark here instead of pandas: this step is the natural place to
demonstrate a distributed-processing tool even though 47K rows fits in
memory trivially — the transformations (explicit schemas, dedup logic,
surrogate keys) are exactly what you'd do at 47M rows, just running on
a local[*] Spark session instead of a cluster.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, BooleanType, DateType
)

RAW_DIR = "data/raw"
OUT_DIR = "data/processed"

results_schema = StructType([
    StructField("date", DateType(), False),
    StructField("home_team", StringType(), False),
    StructField("away_team", StringType(), False),
    StructField("home_score", IntegerType(), True),
    StructField("away_score", IntegerType(), True),
    StructField("tournament", StringType(), True),
    StructField("city", StringType(), True),
    StructField("country", StringType(), True),
    StructField("neutral", BooleanType(), True),
])

goalscorers_schema = StructType([
    StructField("date", DateType(), False),
    StructField("home_team", StringType(), False),
    StructField("away_team", StringType(), False),
    StructField("team", StringType(), True),
    StructField("scorer", StringType(), True),
    StructField("minute", StringType(), True),  # has "NA" strings, cast after read
    StructField("own_goal", BooleanType(), True),
    StructField("penalty", BooleanType(), True),
])

shootouts_schema = StructType([
    StructField("date", DateType(), False),
    StructField("home_team", StringType(), False),
    StructField("away_team", StringType(), False),
    StructField("winner", StringType(), True),
    StructField("first_shooter", StringType(), True),
])


def read_csv(spark, filename, schema):
    return (
        spark.read
        .option("header", True)
        .schema(schema)
        .csv(f"{RAW_DIR}/{filename}")
    )


def clean_results(df):
    trimmed = df
    for c in ("home_team", "away_team", "tournament", "city", "country"):
        trimmed = trimmed.withColumn(c, F.trim(F.col(c)))

    # Natural key (date, home_team, away_team) is NOT unique — same-day
    # doubleheaders exist in the source data (e.g. 1974-02-17 Tahiti vs
    # New Caledonia appears twice with different scores). Hash the full
    # row instead of relying on a natural key for the surrogate id.
    hash_cols = [
        "date", "home_team", "away_team", "home_score", "away_score",
        "tournament", "city", "country", "neutral",
    ]
    with_id = trimmed.withColumn(
        "match_id",
        F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in hash_cols]), 256),
    )

    deduped = with_id.dropDuplicates(["match_id"])

    # Defensive filter — critical keys should never be null based on our
    # profiling, but a real pipeline shouldn't trust that blindly.
    valid = deduped.filter(
        F.col("date").isNotNull()
        & F.col("home_team").isNotNull()
        & F.col("away_team").isNotNull()
    )

    return valid.select(
        "match_id", "date", "home_team", "away_team",
        "home_score", "away_score", "tournament", "city", "country", "neutral",
    )


def clean_shootouts(df):
    trimmed = df
    for c in ("home_team", "away_team", "winner", "first_shooter"):
        trimmed = trimmed.withColumn(c, F.trim(F.col(c)))
    return trimmed


def main():
    spark = (
        SparkSession.builder
        .appName("football-results-cleaning")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # --- results.csv: the fact grain, gets the surrogate match_id ---
    results_raw = read_csv(spark, "results.csv", results_schema)
    results_clean = clean_results(results_raw)
    results_clean.cache()

    # --- goalscorers.csv & shootouts.csv: join back to results on the
    # natural (date, home_team, away_team) triple to inherit match_id,
    # since neither source file carries a match identifier of its own.
    # Known limitation: the 2 same-day-doubleheader matches in results.csv
    # share this triple, so goal/shootout events for those specific
    # matchups fan out to both match_ids. Affects ~2 of 49,506 matches —
    # documented rather than engineered around given the scope. ---
    match_keys = results_clean.select("match_id", "date", "home_team", "away_team")

    goalscorers_raw = read_csv(spark, "goalscorers.csv", goalscorers_schema)
    goalscorers_typed = (
        goalscorers_raw
        .withColumn("home_team", F.trim("home_team"))
        .withColumn("away_team", F.trim("away_team"))
        .withColumn("team", F.trim("team"))
        .withColumn("scorer", F.trim("scorer"))
        .withColumn(
            "minute",
            F.when(F.col("minute") == "NA", None).otherwise(F.col("minute")).cast("int"),
        )
    )
    goalscorers_clean = goalscorers_typed.join(
        match_keys, on=["date", "home_team", "away_team"], how="left"
    ).select(
        "match_id", "date", "home_team", "away_team", "team",
        "scorer", "minute", "own_goal", "penalty",
    )

    shootouts_raw = read_csv(spark, "shootouts.csv", shootouts_schema)
    shootouts_typed = clean_shootouts(shootouts_raw)
    shootouts_clean = shootouts_typed.join(
        match_keys, on=["date", "home_team", "away_team"], how="left"
    ).select("match_id", "date", "home_team", "away_team", "winner", "first_shooter")

    # --- data quality report (printed, not asserted — this is a portfolio
    # pipeline, but the same checks would back dbt tests downstream) ---
    print("=" * 60)
    print("DATA QUALITY REPORT")
    print("=" * 60)
    print(f"results:      {results_raw.count():>7} raw -> {results_clean.count():>7} clean")
    print(f"goalscorers:  {goalscorers_raw.count():>7} raw -> {goalscorers_clean.count():>7} clean")
    print(f"shootouts:    {shootouts_raw.count():>7} raw -> {shootouts_clean.count():>7} clean")

    unmatched_goals = goalscorers_clean.filter(F.col("match_id").isNull()).count()
    unmatched_shootouts = shootouts_clean.filter(F.col("match_id").isNull()).count()
    print(f"goalscorers rows with no matching result row: {unmatched_goals}")
    print(f"shootouts rows with no matching result row:   {unmatched_shootouts}")
    print("=" * 60)

    # --- write ---
    (results_clean.repartition(1).write.mode("overwrite").parquet(f"{OUT_DIR}/results"))
    (goalscorers_clean.repartition(1).write.mode("overwrite").parquet(f"{OUT_DIR}/goalscorers"))
    (shootouts_clean.repartition(1).write.mode("overwrite").parquet(f"{OUT_DIR}/shootouts"))

    print(f"Wrote cleaned Parquet to {OUT_DIR}/{{results,goalscorers,shootouts}}")
    spark.stop()


if __name__ == "__main__":
    main()
