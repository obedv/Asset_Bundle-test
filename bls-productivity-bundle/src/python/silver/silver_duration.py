from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_duration",
    comment="Cleaned duration lookup from pr.duration (indexes vs percent-change basis).",
)
def silver_duration():
    return (
        spark.read.table("bronze_duration")
        .select(
            F.trim("duration_code").alias("duration_code"),
            F.trim("duration_text").alias("duration_text"),
            F.trim("display_level").cast("int").alias("display_level"),
            F.trim("selectable").alias("selectable"),
            F.trim("sort_sequence").cast("int").alias("sort_sequence"),
        )
        .dropDuplicates(["duration_code"])
    )
