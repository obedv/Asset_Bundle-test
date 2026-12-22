from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_period",
    comment="Cleaned period lookup from pr.period; M13, Q05 and S03 are annual averages.",
)
def silver_period():
    return (
        spark.read.table("bronze_period")
        .select(
            F.trim("period").alias("period"),
            F.trim("period_abbr").alias("period_abbr"),
            F.trim("period_name").alias("period_name"),
        )
        .dropDuplicates(["period"])
    )
