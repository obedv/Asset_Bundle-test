from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_measure",
    comment="Cleaned measure lookup from pr.measure (e.g. Employment, Unit labor costs).",
)
def silver_measure():
    return (
        spark.read.table("bronze_measure")
        .select(
            F.trim("measure_code").alias("measure_code"),
            F.trim("measure_text").alias("measure_text"),
            F.trim("display_level").cast("int").alias("display_level"),
            F.trim("selectable").alias("selectable"),
            F.trim("sort_sequence").cast("int").alias("sort_sequence"),
        )
        .dropDuplicates(["measure_code"])
    )
