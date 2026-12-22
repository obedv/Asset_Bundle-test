from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_class",
    comment="Cleaned worker-class lookup from pr.class (e.g. All workers, Employees).",
)
def silver_class():
    return (
        spark.read.table("bronze_class")
        .select(
            F.trim("class_code").alias("class_code"),
            F.trim("class_text").alias("class_text"),
            F.trim("display_level").cast("int").alias("display_level"),
            F.trim("selectable").alias("selectable"),
            F.trim("sort_sequence").cast("int").alias("sort_sequence"),
        )
        .dropDuplicates(["class_code"])
    )
