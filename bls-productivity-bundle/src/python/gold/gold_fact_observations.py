from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_fact_observations",
    comment=(
        "Star-schema fact table: one row per (series_id, year, period) observation with "
        "derived period semantics. M13, Q05 and S03 are annual averages. Base period for "
        "index series is 2005=100."
    ),
    cluster_by=["series_id"],
)
def gold_fact_observations():
    obs = (
        spark.read.table("silver_observations")
        .withColumn("period_type", F.substring("period", 1, 1))
        .withColumn("period_num", F.substring("period", 2, 3).cast("int"))
    )
    # Calendar date each period refers to; annual averages map to Dec 31 of the year.
    period_start_date = (
        F.when(
            (F.col("period_type") == "M") & (F.col("period_num") <= 12),
            F.make_date("year", "period_num", F.lit(1)),
        )
        .when(
            (F.col("period_type") == "M") & (F.col("period_num") == 13),
            F.make_date("year", F.lit(12), F.lit(31)),
        )
        .when(
            (F.col("period_type") == "Q") & (F.col("period_num") <= 4),
            F.make_date("year", (F.col("period_num") - 1) * 3 + 1, F.lit(1)),
        )
        .when(
            (F.col("period_type") == "Q") & (F.col("period_num") == 5),
            F.make_date("year", F.lit(12), F.lit(31)),
        )
        .when(
            (F.col("period_type") == "S") & (F.col("period_num") == 1),
            F.make_date("year", F.lit(1), F.lit(1)),
        )
        .when(
            (F.col("period_type") == "S") & (F.col("period_num") == 2),
            F.make_date("year", F.lit(7), F.lit(1)),
        )
        .when(
            (F.col("period_type") == "S") & (F.col("period_num") == 3),
            F.make_date("year", F.lit(12), F.lit(31)),
        )
    )
    period_name = spark.read.table("silver_period").select("period", "period_name")
    return (
        obs.withColumn("period_start_date", period_start_date)
        .withColumn(
            "is_annual_average",
            F.col("period").isin("M13", "Q05", "S03"),
        )
        .join(period_name, "period", "left")
        .select(
            "series_id",
            "year",
            "period",
            "period_type",
            "period_name",
            "period_start_date",
            "is_annual_average",
            "value",
            "footnote_codes",
            "source_file",
        )
    )
