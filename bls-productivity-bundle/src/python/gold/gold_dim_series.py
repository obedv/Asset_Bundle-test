from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_dim_series",
    comment=(
        "Star-schema series dimension: pr.series enriched with all mapping-file text "
        "(sector, class, measure, duration, seasonal, footnotes). One row per series_id."
    ),
)
def gold_dim_series():
    series = spark.read.table("silver_series")
    sector = spark.read.table("silver_sector").select("sector_code", "sector_name")
    klass = spark.read.table("silver_class").select("class_code", "class_text")
    measure = spark.read.table("silver_measure").select("measure_code", "measure_text")
    duration = spark.read.table("silver_duration").select("duration_code", "duration_text")
    seasonal = spark.read.table("silver_seasonal")
    footnote = spark.read.table("silver_footnote")

    # footnote_codes is a comma-separated list (e.g. 'R,P'); resolve each code to text.
    footnote_texts = (
        series.select("series_id", F.explode(F.split(F.coalesce("footnote_codes", F.lit("")), ",")).alias("footnote_code"))
        .where(F.col("footnote_code") != "")
        .join(footnote, "footnote_code", "left")
        .groupBy("series_id")
        .agg(F.collect_set("footnote_text").alias("footnote_texts"))
    )

    return (
        series.join(sector, "sector_code", "left")
        .join(klass, "class_code", "left")
        .join(measure, "measure_code", "left")
        .join(duration, "duration_code", "left")
        .join(seasonal, series.seasonal == seasonal.seasonal_code, "left")
        .join(footnote_texts, "series_id", "left")
        .select(
            "series_id",
            "series_title",
            "sector_code",
            "sector_name",
            "class_code",
            "class_text",
            "measure_code",
            "measure_text",
            "duration_code",
            "duration_text",
            "seasonal",
            "seasonal_text",
            "base_year",
            "footnote_codes",
            "footnote_texts",
            "begin_year",
            "begin_period",
            "end_year",
            "end_period",
        )
    )
