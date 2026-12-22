from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_series",
    comment=(
        "Cleaned series catalog from pr.series. series_id decomposes as "
        "PR + seasonal + sector_code + class_code + measure_code + duration_code. "
        "footnote_codes is a comma-separated list."
    ),
)
def silver_series():
    return (
        spark.read.table("bronze_series")
        .select(
            F.trim("series_id").alias("series_id"),
            F.trim("sector_code").alias("sector_code"),
            F.trim("class_code").alias("class_code"),
            F.trim("measure_code").alias("measure_code"),
            F.trim("duration_code").alias("duration_code"),
            F.trim("seasonal").alias("seasonal"),
            F.when(F.trim("base_year") == "-", F.lit(None))
            .otherwise(F.trim("base_year").cast("int"))
            .alias("base_year"),
            F.when(F.trim("footnote_codes") == "", F.lit(None))
            .otherwise(F.trim("footnote_codes"))
            .alias("footnote_codes"),
            F.trim("series_title").alias("series_title"),
            F.trim("begin_year").cast("int").alias("begin_year"),
            F.trim("begin_period").alias("begin_period"),
            F.trim("end_year").cast("int").alias("end_year"),
            F.trim("end_period").alias("end_period"),
        )
        .dropDuplicates(["series_id"])
    )
