<<<<<<< HEAD
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, upper, sum as _sum, desc
from awsglue.dynamicframe import DynamicFrame

# Inicialização
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Caminho de entrada e saída
input_path = "s3://labglue-murilo/lab-glue/input/nomes.csv"
output_path = "s3://labglue-murilo/frequencia_registro_nomes_eua/"

df = spark.read.option("header", "true").csv(input_path)

df = df.withColumn("total", col("total").cast("int")).withColumn("ano", col("ano").cast("int"))

df_upper = df.withColumn("nome", upper(col("nome")))

print("Total de linhas:", df_upper.count())

agrupado = df_upper.groupBy("ano", "sexo").agg(_sum("total").alias("total_nomes"))
agrupado = agrupado.orderBy(desc("ano"))
agrupado.show()

feminino_top = df_upper.filter(col("sexo") == "F").orderBy(desc("total")).select("nome", "ano", "total").first()

print("Nome feminino mais frequente:", feminino_top["nome"])
print("Ano:", feminino_top["ano"])

masculino_top = df_upper.filter(col("sexo") == "M").orderBy(desc("total")).select("nome", "ano", "total").first()

print("Nome masculino mais frequente:", masculino_top["nome"])
print("Ano:", masculino_top["ano"])

total_por_ano = df_upper.groupBy("ano").agg(_sum("total").alias("total_registros")).orderBy("ano").limit(10)

total_por_ano.show()

dynamic_frame = DynamicFrame.fromDF(df_upper, glueContext, "dynamic_frame")

glueContext.write_dynamic_frame.from_options(
    frame=dynamic_frame,
    connection_type="s3",
    connection_options={
        "path": output_path,
        "partitionKeys": ["sexo", "ano"]
    },
    format="json"
)

job.commit()
=======
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, upper, sum as _sum, desc
from awsglue.dynamicframe import DynamicFrame

# Inicialização
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Caminho de entrada e saída
input_path = "s3://labglue-murilo/lab-glue/input/nomes.csv"
output_path = "s3://labglue-murilo/frequencia_registro_nomes_eua/"

df = spark.read.option("header", "true").csv(input_path)

df = df.withColumn("total", col("total").cast("int")).withColumn("ano", col("ano").cast("int"))

df_upper = df.withColumn("nome", upper(col("nome")))

print("Total de linhas:", df_upper.count())

agrupado = df_upper.groupBy("ano", "sexo").agg(_sum("total").alias("total_nomes"))
agrupado = agrupado.orderBy(desc("ano"))
agrupado.show()

feminino_top = df_upper.filter(col("sexo") == "F").orderBy(desc("total")).select("nome", "ano", "total").first()

print("Nome feminino mais frequente:", feminino_top["nome"])
print("Ano:", feminino_top["ano"])

masculino_top = df_upper.filter(col("sexo") == "M").orderBy(desc("total")).select("nome", "ano", "total").first()

print("Nome masculino mais frequente:", masculino_top["nome"])
print("Ano:", masculino_top["ano"])

total_por_ano = df_upper.groupBy("ano").agg(_sum("total").alias("total_registros")).orderBy("ano").limit(10)

total_por_ano.show()

dynamic_frame = DynamicFrame.fromDF(df_upper, glueContext, "dynamic_frame")

glueContext.write_dynamic_frame.from_options(
    frame=dynamic_frame,
    connection_type="s3",
    connection_options={
        "path": output_path,
        "partitionKeys": ["sexo", "ano"]
    },
    format="json"
)

job.commit()
>>>>>>> 26833316cd0ade28f96d686af709df1c3fa6d920
