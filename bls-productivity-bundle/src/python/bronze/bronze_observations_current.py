from pyspark import pipelines as dp

SOURCE_DIR = "/Volumes/workspace/default/rearc/pr"


@dp.table(
    name="bronze_observations_current",
    comment=(
        "Raw BLS Major Sector Productivity and Costs observations from "
        "pr.data.0.Current (current year-to-date data). Column names are "
        "normalized (BLS pads headers) and new BLS columns are auto-added; "
        "bronze accepts data as-is and only records soft quality metrics, "
        "while hard validation lives in silver_observations."
    ),
)
# Soft expectations: metrics only, never drop rows (bronze = raw landing).
# A sudden violation rate is the tripwire that BLS changed the file layout.
@dp.expect("series_id matches BLS format", "TRIM(series_id) RLIKE '^PRS[0-9]{8}$'")
@dp.expect("year is 19xx/20xx", "TRIM(year) RLIKE '^(19|20)[0-9]{2}$'")
@dp.expect("period is Q/M/S coded", "TRIM(period) RLIKE '^(Q0[1-5]|M[0-9]{2}|S0[1-3])$'")
@dp.expect("value is numeric or empty", "TRIM(value) = '' OR TRIM(value) RLIKE '^-?[0-9]+(\\.[0-9]+)?$'")
def bronze_observations_current():
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.allowOverwrites", "true")
        # Auto Loader infers CSV columns as strings; brand-new BLS columns
        # are added to the table automatically, never rescued.
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("header", "true")
        .option("sep", "\\t")
        .option("encoding", "ISO-8859-1")
        .option("pathGlobFilter", "pr.data.0.Current")
        .load(SOURCE_DIR)
    )
    # BLS headers are padded with spaces; normalize column names.
    return df.toDF(*[c.strip() for c in df.columns]).select("*", "_metadata")
