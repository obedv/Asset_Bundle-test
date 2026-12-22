from pyspark import pipelines as dp

SOURCE_DIR = "/Volumes/workspace/default/rearc/pr"


@dp.table(
    name="bronze_class",
    comment=(
        "Raw worker-class mapping file from pr.class. Known columns are "
        "pinned via schema hints, unexpected data lands in _rescued_data, and "
        "new BLS columns are auto-added; bronze accepts data as-is and only "
        "records soft quality metrics, while hard validation lives in "
        "silver_class."
    ),
)
# Soft expectations: metrics only, never drop rows (bronze = raw landing).
@dp.expect("class_code present", "TRIM(class_code) != ''")
def bronze_class():
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.allowOverwrites", "true")
        # New BLS columns are appended to the table automatically.
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        # Pin the known columns via schema hints (a full .schema() pin is
        # incompatible with addNewColumns). Inference stays on, so the
        # auto-included _rescued_data column (type drift, casing) keeps
        # matching the existing table.
        .option(
            "cloudFiles.schemaHints",
            "class_code STRING, class_text STRING, display_level STRING, "
            "selectable STRING, sort_sequence STRING",
        )
        .option("header", "true")
        .option("sep", "\t")
        .option("encoding", "ISO-8859-1")
        .option("pathGlobFilter", "pr.class")
        .load(SOURCE_DIR)
    )
    # BLS headers are padded with spaces; normalize column names.
    return df.toDF(*[c.strip() for c in df.columns]).select("*", "_metadata")

