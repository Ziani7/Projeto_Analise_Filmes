import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import col

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

input_path = "s3://data-lake-do-murilo/Raw/Local/CSV/Movies/2025/07/17/movies.csv"
output_path = "s3://data-lake-do-murilo/Trusted/Local/PARQUET/2025/07/17/"

df = spark.read.option("header", "true").option("delimiter", "|").option("inferSchema", "true").csv(input_path)

colunas_desejadas = [
    "id",
    "tituloPincipal",
    "tituloOriginal",
    "anoLancamento",
    "tempoMinutos",
    "notaMedia",
    "numeroVotos"
]
df = df.select(colunas_desejadas).dropDuplicates(["id"]).filter(col("numeroVotos") >= 10000).filter(col("genero").contains("War") | col("genero").contains("Crime"))

dynamic_dyf = DynamicFrame.fromDF(df, glueContext, "trusted_dyf")

glueContext.write_dynamic_frame.from_options(
    frame=dynamic_dyf,
    connection_type="s3",
    connection_options={
        "path": output_path,
        "partitionKeys": []
    },
    format="parquet",
    format_options={"compression": "snappy"}
)

job.commit()
