from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_population",
    comment="Gold population dimension (one row per nation-year), matching gold_population_sql.",
)
def gold_population():
    return (
        spark.read.table("silver_population")
        .select(
            F.col("nation_id").cast("string").alias("nation_id"),
            F.col("nation").cast("string").alias("nation"),
            F.col("year").cast("int").alias("year"),
            F.col("population").cast("long").alias("population"),
        )
        .dropDuplicates(["nation_id", "year"])
    )
