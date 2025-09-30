<<<<<<< HEAD
from pyspark.sql import SparkSession
from pyspark import SparkContext, SQLContext
from pyspark.sql.functions import rand, when, udf
from pyspark.sql.types import StringType, IntegerType
import random

spark = SparkSession.builder.master("local[*]").appName("Exercicio Intro").getOrCreate()

print("Lendo arquivo nomes_aleatorios.txt...")
df_nomes = spark.read.csv("nomes_aleatorios.txt")
df_nomes = df_nomes.withColumnRenamed("_c0", "Nome")
df_nomes.show(5)

print("\nSchema do DataFrame:")
df_nomes.printSchema()
print("\nExibindo 10 nomes:")
df_nomes.show(10)

df_nomes = df_nomes.withColumn(
    "Escolaridade",
    when(rand() < 0.33, "Fundamental")
    .when(rand() < 0.66, "Médio")
    .otherwise("Superior")
)

paises = ['Brasil', 'Argentina', 'Uruguai', 'Paraguai', 'Chile', 'Bolívia',
          'Peru', 'Equador', 'Colômbia', 'Venezuela', 'Guiana', 'Suriname', 'Guiana Francesa']

random_pais = udf(lambda: random.choice(paises), StringType())
df_nomes = df_nomes.withColumn("Pais", random_pais())

random_ano = udf(lambda: random.randint(1945, 2010), IntegerType())
df_nomes = df_nomes.withColumn("AnoNascimento", random_ano())

df_select = df_nomes.filter(df_nomes["AnoNascimento"] >= 2001)
print("\nPessoas nascidas a partir de 2001 (DataFrame):")
df_select.select("Nome").show(10)

df_nomes.createOrReplaceTempView("pessoas")
print("\nPessoas nascidas a partir de 2001 (Spark SQL):")
df_select_sql = spark.sql("SELECT Nome FROM pessoas WHERE AnoNascimento >= 2001")
df_select_sql.show(10)

df_millennials = df_nomes.filter(
    (df_nomes["AnoNascimento"] >= 1980) & (df_nomes["AnoNascimento"] <= 1994)
)
print(f"\nTotal de Millennials (1980-1994): {df_millennials.count()}")

print("\nTotal de Millennials via SQL:")
spark.sql("SELECT COUNT(*) AS TotalMillennials FROM pessoas WHERE AnoNascimento BETWEEN 1980 AND 1994").show()

df_nomes = df_nomes.withColumn(
    "Geracao",
    when((df_nomes["AnoNascimento"] >= 1944) & (df_nomes["AnoNascimento"] <= 1964), "Baby Boomers")
    .when((df_nomes["AnoNascimento"] >= 1965) & (df_nomes["AnoNascimento"] <= 1979), "Geração X")
    .when((df_nomes["AnoNascimento"] >= 1980) & (df_nomes["AnoNascimento"] <= 1994), "Millennials")
    .when((df_nomes["AnoNascimento"] >= 1995) & (df_nomes["AnoNascimento"] <= 2015), "Geração Z")
)

df_nomes.createOrReplaceTempView("pessoas")

print("\nQuantidade de pessoas por país e geração:")
df_geracoes = spark.sql("SELECT Pais, Geracao, COUNT(*) AS Quantidade FROM pessoas WHERE Geracao IS NOT NULL GROUP BY Pais, Geracao ORDER BY Pais, Geracao, Quantidade")

df_geracoes.show(truncate=False)

spark.stop()
=======
from pyspark.sql import SparkSession
from pyspark import SparkContext, SQLContext
from pyspark.sql.functions import rand, when, udf
from pyspark.sql.types import StringType, IntegerType
import random

spark = SparkSession.builder.master("local[*]").appName("Exercicio Intro").getOrCreate()

print("Lendo arquivo nomes_aleatorios.txt...")
df_nomes = spark.read.csv("nomes_aleatorios.txt")
df_nomes = df_nomes.withColumnRenamed("_c0", "Nome")
df_nomes.show(5)

print("\nSchema do DataFrame:")
df_nomes.printSchema()
print("\nExibindo 10 nomes:")
df_nomes.show(10)

df_nomes = df_nomes.withColumn(
    "Escolaridade",
    when(rand() < 0.33, "Fundamental")
    .when(rand() < 0.66, "Médio")
    .otherwise("Superior")
)

paises = ['Brasil', 'Argentina', 'Uruguai', 'Paraguai', 'Chile', 'Bolívia',
          'Peru', 'Equador', 'Colômbia', 'Venezuela', 'Guiana', 'Suriname', 'Guiana Francesa']

random_pais = udf(lambda: random.choice(paises), StringType())
df_nomes = df_nomes.withColumn("Pais", random_pais())

random_ano = udf(lambda: random.randint(1945, 2010), IntegerType())
df_nomes = df_nomes.withColumn("AnoNascimento", random_ano())

df_select = df_nomes.filter(df_nomes["AnoNascimento"] >= 2001)
print("\nPessoas nascidas a partir de 2001 (DataFrame):")
df_select.select("Nome").show(10)

df_nomes.createOrReplaceTempView("pessoas")
print("\nPessoas nascidas a partir de 2001 (Spark SQL):")
df_select_sql = spark.sql("SELECT Nome FROM pessoas WHERE AnoNascimento >= 2001")
df_select_sql.show(10)

df_millennials = df_nomes.filter(
    (df_nomes["AnoNascimento"] >= 1980) & (df_nomes["AnoNascimento"] <= 1994)
)
print(f"\nTotal de Millennials (1980-1994): {df_millennials.count()}")

print("\nTotal de Millennials via SQL:")
spark.sql("SELECT COUNT(*) AS TotalMillennials FROM pessoas WHERE AnoNascimento BETWEEN 1980 AND 1994").show()

df_nomes = df_nomes.withColumn(
    "Geracao",
    when((df_nomes["AnoNascimento"] >= 1944) & (df_nomes["AnoNascimento"] <= 1964), "Baby Boomers")
    .when((df_nomes["AnoNascimento"] >= 1965) & (df_nomes["AnoNascimento"] <= 1979), "Geração X")
    .when((df_nomes["AnoNascimento"] >= 1980) & (df_nomes["AnoNascimento"] <= 1994), "Millennials")
    .when((df_nomes["AnoNascimento"] >= 1995) & (df_nomes["AnoNascimento"] <= 2015), "Geração Z")
)

df_nomes.createOrReplaceTempView("pessoas")

print("\nQuantidade de pessoas por país e geração:")
df_geracoes = spark.sql("SELECT Pais, Geracao, COUNT(*) AS Quantidade FROM pessoas WHERE Geracao IS NOT NULL GROUP BY Pais, Geracao ORDER BY Pais, Geracao, Quantidade")

df_geracoes.show(truncate=False)

spark.stop()
>>>>>>> 26833316cd0ade28f96d686af709df1c3fa6d920
