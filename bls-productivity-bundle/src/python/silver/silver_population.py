from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_population",
    comment="US national population by year from pr.population.txt (Census ACS 1-year estimate, table B01003). Reference data, not part of the BLS PR star schema.",
)
def silver_population():
    return (
        spark.read.option("multiLine", True)
        .json("/Volumes/workspace/default/rearc/pr/pr.population.txt")
        .select(F.explode("data").alias("record"))
        .select(
            F.col("record").getField("Nation ID").cast("string").alias("nation_id"),
            F.col("record").getField("Nation").cast("string").alias("nation"),
            F.col("record").getField("Year").cast("int").alias("year"),
            F.col("record").getField("Population").cast("long").alias("population"),
        )
        .dropDuplicates(["year"])
    )
