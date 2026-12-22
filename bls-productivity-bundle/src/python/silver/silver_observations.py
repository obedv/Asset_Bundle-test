from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_observations",
    comment=(
        "Cleaned observations from pr.data.0.Current and pr.data.1.AllData, deduplicated "
        "to one row per (series_id, year, period). When both files carry the same key, "
        "the value from pr.data.0.Current (latest release) wins; within the same file "
        "the most recently modified copy wins, so re-ingested re-publishes never flip "
        "results. footnote_codes is a comma-separated list (e.g. 'R,P'). Hard validation "
        "lives here in silver, not bronze."
    ),
)
@dp.expect_all_or_drop(
    {
        "series_id matches BLS format": "series_id RLIKE '^PRS[0-9]{8}$'",
        "year is plausible": "year >= 1947 AND year <= 2100",
        # Q05 = annual average (per pr.period); M13/S03 also annual.
        "period is Q/M/S coded": "period RLIKE '^(Q0[1-5]|M[0-9]{2}|S0[1-3])$'",
    }
)
def silver_observations():
    def read_bronze(table, source):
        return spark.read.table(table).select(
            F.trim("series_id").alias("series_id"),
            F.trim("year").cast("int").alias("year"),
            F.trim("period").alias("period"),
            F.trim("value").alias("value_str"),
            F.trim("footnote_codes").alias("footnote_codes"),
            F.lit(source).alias("source_file"),
            # From the _metadata struct bronze carries: lets the dedupe pick
            # the newest re-published version deterministically (idempotency).
            F.col("_metadata.file_modification_time").cast("timestamp").alias(
                "file_modification_time"
            ),
        )

    current = read_bronze("bronze_observations_current", "current")
    all_data = read_bronze("bronze_observations_alldata", "all_data")

    ranked = (
        current.unionByName(all_data)
        .withColumn(
            "value",
            F.when(
                F.col("value_str").rlike("^-?[0-9]+(\\.[0-9]+)?$"),
                F.col("value_str").cast("double"),
            ),
        )
        .withColumn(
            "footnote_codes",
            F.when(F.col("footnote_codes") == "", F.lit(None)).otherwise(F.col("footnote_codes")),
        )
        .withColumn(
            "rank",
            F.row_number().over(
                Window.partitionBy("series_id", "year", "period").orderBy(
                    F.when(F.col("source_file") == "current", 0).otherwise(1),
                    F.col("file_modification_time").desc(),
                )
            ),
        )
    )
    return ranked.where(F.col("rank") == 1).select(
        "series_id", "year", "period", "value", "footnote_codes", "source_file"
    )

  