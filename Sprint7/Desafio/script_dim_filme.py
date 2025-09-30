import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, concat_ws, to_date, year

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

SOURCE_PATH = "s3://data-lake-do-murilo/Trusted/TMDB/PARQUET/2025/08/08/"
OUTPUT_BASE = f"s3://data-lake-do-murilo/Refined/TMDB/PARQUET/{datetime.today().strftime('%Y/%m/%d')}/dim_filme/"
GLUE_DATABASE = "tmdb_refined"
GLUE_TABLE = "dim_filme"
PARTITION_COL = "ano_lancamento"

df = spark.read.parquet(SOURCE_PATH)

df_dim = (
    df
    .withColumn("release_date_parsed", to_date(col("release_date"), "yyyy-MM-dd"))
    .withColumn(PARTITION_COL, year(col("release_date_parsed")).cast("int"))
    .select(
        col("id").alias("id_filme"),
        col("title"),
        concat_ws(", ", col("genres")).alias("generos"),
        col("release_date_parsed").alias("release_date"),
        col(PARTITION_COL)
    )
    .dropDuplicates(["id_filme"])
)

from awsglue.dynamicframe import DynamicFrame
dyf = DynamicFrame.fromDF(df_dim, glueContext, "dyf_dim_filme")

sink = glueContext.getSink(
    path=OUTPUT_BASE,
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[PARTITION_COL],
    compression="snappy",
    enableUpdateCatalog=True,
    transformation_ctx="sink_dim_filme"
)
sink.setCatalogInfo(catalogDatabase=GLUE_DATABASE, catalogTableName=GLUE_TABLE)
sink.setFormat("parquet")
sink.writeFrame(dyf)

job.commit()
