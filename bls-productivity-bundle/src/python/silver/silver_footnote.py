from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_footnote",
    comment="Cleaned footnote lookup from pr.footnote (e.g. R = revised).",
)
def silver_footnote():
    return (
        spark.read.table("bronze_footnote")
        .select(
            F.trim("footnote_code").alias("footnote_code"),
            F.trim("footnote_text").alias("footnote_text"),
        )
        .dropDuplicates(["footnote_code"])
    )
