from pyspark import pipelines as dp

SOURCE_DIR = "/Volumes/workspace/default/rearc/pr"


@dp.table(
    name="bronze_footnote",
    comment=(
        "Raw footnote mapping file from pr.footnote (e.g. R = revised). Column "
        "names are normalized (BLS pads headers) and new BLS columns are "
        "auto-added; bronze accepts data as-is and only records soft quality "
        "metrics, while hard validation lives in silver_footnote."
    ),
)
# Soft expectations: metrics only, never drop rows (bronze = raw landing).
@dp.expect("footnote_code present", "TRIM(footnote_code) != ''")
def bronze_footnote():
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
        .option("pathGlobFilter", "pr.footnote")
        .load(SOURCE_DIR)
    )
    # BLS headers are padded with spaces; normalize column names.
    return df.toDF(*[c.strip() for c in df.columns]).select("*", "_metadata")
