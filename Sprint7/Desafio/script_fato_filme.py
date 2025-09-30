import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import to_date, year, month, dayofmonth, when, col, floor
from awsglue.dynamicframe import DynamicFrame

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

SOURCE_PATH = "s3://data-lake-do-murilo/Trusted/TMDB/PARQUET/2025/08/08/"
OUTPUT_BASE = f"s3://data-lake-do-murilo/Refined/TMDB/PARQUET/{datetime.today().strftime('%Y/%m/%d')}/fato_filme/"
GLUE_DATABASE = "tmdb_refined"
GLUE_TABLE = "fato_filme"
PARTITION_KEYS = ["ano_lancamento", "decada"]

df = spark.read.parquet(SOURCE_PATH)

df_f = (
    df
    .withColumn("release_date_parsed", to_date(col("release_date"), "yyyy-MM-dd"))
    .withColumn("ano_lancamento", year(col("release_date_parsed")).cast("int"))
    .withColumn("mes_lancamento", month(col("release_date_parsed")).cast("int"))
    .withColumn("dia_lancamento", dayofmonth(col("release_date_parsed")).cast("int"))
    .withColumn("decada", (floor(col("ano_lancamento")/10)*10).cast("int"))
    .withColumn("budget_clean", col("budget").cast("double"))
    .withColumn("revenue_clean", col("revenue").cast("double"))
    .withColumn("retorno_financeiro",
                when((col("budget_clean").isNull()) | (col("budget_clean") == 0), None)
                .otherwise((col("revenue_clean") / col("budget_clean")).cast("double")))
    .select(
        col("id").alias("id_filme"),
        "ano_lancamento",
        "mes_lancamento",
        "dia_lancamento",
        "decada",
        col("budget_clean").cast("long").alias("budget"),
        col("revenue_clean").cast("long").alias("revenue"),
        col("runtime").cast("long"),
        col("popularity").cast("double"),
        col("vote_average").cast("double"),
        col("vote_count").cast("long"),
        "retorno_financeiro"
    )
)


dyf = DynamicFrame.fromDF(df_f, glueContext, "dyf_fato_filme")

sink = glueContext.getSink(
    path=OUTPUT_BASE,
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=PARTITION_KEYS,
    compression="snappy",
    enableUpdateCatalog=True,
    transformation_ctx="sink_fato_filme"
)
sink.setCatalogInfo(catalogDatabase=GLUE_DATABASE, catalogTableName=GLUE_TABLE)
sink.setFormat("parquet")
sink.writeFrame(dyf)

job.commit()
