from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_seasonal",
    comment="Cleaned seasonal-adjustment lookup from pr.seasonal (S/U).",
)
def silver_seasonal():
    return (
        spark.read.table("bronze_seasonal")
        .select(
            F.trim("Seasonal_code").alias("seasonal_code"),
            F.trim("Seasonal_text").alias("seasonal_text"),
        )
        .dropDuplicates(["seasonal_code"])
    )
