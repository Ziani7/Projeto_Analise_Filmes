import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import to_date, year, month, dayofmonth, concat, lpad

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

SOURCE_PATH = "s3://data-lake-do-murilo/Trusted/TMDB/PARQUET/2025/08/08/"
OUTPUT_BASE = f"s3://data-lake-do-murilo/Refined/TMDB/PARQUET/{datetime.today().strftime('%Y/%m/%d')}/dim_tempo/"
GLUE_DATABASE = "tmdb_refined"
GLUE_TABLE = "dim_tempo"
PARTITION_KEYS = ["ano","mes"]

df = spark.read.parquet(SOURCE_PATH)

df_t = (
    df
    .withColumn("release_date_parsed", to_date(col("release_date"), "yyyy-MM-dd"))
    .filter(col("release_date_parsed").isNotNull())
    .withColumn("ano", year(col("release_date_parsed")).cast("int"))
    .withColumn("mes", month(col("release_date_parsed")).cast("int"))
    .withColumn("dia", dayofmonth(col("release_date_parsed")).cast("int"))
)

df_t = df_t.withColumn(
    "id_data",
    (col("ano") * 10000 + col("mes") * 100 + col("dia")).cast("int")
).select(
    "id_data",
    col("release_date_parsed").alias("data_completa"),
    "ano",
    "mes",
    "dia"
).dropDuplicates(["id_data"])

from awsglue.dynamicframe import DynamicFrame
dyf = DynamicFrame.fromDF(df_t, glueContext, "dyf_dim_tempo")

sink = glueContext.getSink(
    path=OUTPUT_BASE,
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=PARTITION_KEYS,
    compression="snappy",
    enableUpdateCatalog=True,
    transformation_ctx="sink_dim_tempo"
)
sink.setCatalogInfo(catalogDatabase=GLUE_DATABASE, catalogTableName=GLUE_TABLE)
sink.setFormat("parquet")
sink.writeFrame(dyf)

job.commit()
