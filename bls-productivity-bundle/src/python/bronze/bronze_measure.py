from pyspark import pipelines as dp

SOURCE_DIR = "/Volumes/workspace/default/rearc/pr"


@dp.table(
    name="bronze_measure",
    comment=(
        "Raw measure mapping file from pr.measure (e.g. Employment, Unit labor "
        "costs). Column names are normalized (BLS pads headers) and new BLS "
        "columns are auto-added; bronze accepts data as-is and only records "
        "soft quality metrics, while hard validation lives in silver_measure."
    ),
)
# Soft expectations: metrics only, never drop rows (bronze = raw landing).
@dp.expect("measure_code present", "TRIM(measure_code) != ''")
def bronze_measure():
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.allowOverwrites", "true")
        # Auto Loader infers CSV columns as strings; brand-new BLS columns
        # are added to the table automatically, never rescued.
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("header", "true")
        .option("sep", "\t")
        .option("encoding", "ISO-8859-1")
        .option("pathGlobFilter", "pr.measure")
        .load(SOURCE_DIR)
    )
    # BLS headers are padded with spaces; normalize column names.
    return df.toDF(*[c.strip() for c in df.columns]).select("*", "_metadata")
