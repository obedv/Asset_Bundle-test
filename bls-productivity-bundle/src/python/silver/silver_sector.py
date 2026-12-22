from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_sector",
    comment=(
        "Cleaned sector lookup from pr.sector (Business, Nonfarm Business, "
        "Nonfinancial Corporations, Manufacturing, Durable, Nondurable)."
    ),
)
def silver_sector():
    return (
        spark.read.table("bronze_sector")
        .select(
            F.trim("sector_code").alias("sector_code"),
            F.trim("sector_name").alias("sector_name"),
            F.trim("display_level").cast("int").alias("display_level"),
            F.trim("selectable").alias("selectable"),
            F.trim("sort_sequence").cast("int").alias("sort_sequence"),
        )
        .dropDuplicates(["sector_code"])
    )
