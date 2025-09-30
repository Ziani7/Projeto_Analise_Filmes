import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col
from pyspark.sql import SparkSession

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

input_path = "s3://data-lake-do-murilo/Raw/TMDB/JSON/2025/08/01/"

output_path = "s3://data-lake-do-murilo/Trusted/TMDB/PARQUET/2025/08/01/"

df = spark.read.json(input_path)

df.write.mode("overwrite").format("parquet").save(output_path)

job.commit()

