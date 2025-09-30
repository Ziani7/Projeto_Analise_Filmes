<<<<<<< HEAD
# Desafio

Na *Sprint* 6 demos continuidade ao desafio final, realizando a terceira entrega do mesmo, nesta etapa foram padronizados e catalogados os dados obtidos na primeira e segunda etapa utilizando o **AWS Glue**.

# Etapas

1. Primeiramente foi necessário decidir os tratamentos necessários nos dados crus obtidos na primeira etapa do desafio final. Como as questões já estavam definidas, foi fácil definir o que seria mantido.

2. Uma vez que os tratamentos estão decididos, precisamos desenvolver o código que vai adicionar estes tratamentos e catalogar estes dados para serem acessados pelo **AWS Athena** posteriormente.

Segue o código ***PySpark*** utilizado no *script* do **AWS Glue** e sua explicação:

---

Importa as bibliotecas necessárias do AWS Glue, Apache Spark e PySpark para permitir a leitura de dados, transformações e gravação no S3.

    import sys
    from awsglue.transforms import *
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.dynamicframe import DynamicFrame
    from pyspark.sql.functions import col

---

Inicializa o contexto do Spark, do Glue e do Glue Job. Isso é essencial para que o Glue saiba que está iniciando um job e possa gerenciá-lo.

    args = getResolvedOptions(sys.argv, ['JOB_NAME'])
    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args['JOB_NAME'], args)

---
Define o caminho de entrada (arquivo CSV na camada Raw) e o caminho de saída (onde o Parquet tratado será salvo na camada Trusted).

    input_path = "s3://data-lake-do-murilo/Raw/Local/CSV/Movies/2025/07/17/movies.csv"
    output_path = "s3://data-lake-do-murilo/Trusted/Local/PARQUET/2025/07/17/"

---
* Lê o arquivo CSV usando Spark, considerando que os campos estão separados por | e têm cabeçalho.

* Seleciona apenas as colunas necessárias.

* Remove registros com IDs duplicados.

* Filtra apenas os filmes com 10.000 ou mais votos.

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
        df = df.select(colunas_desejadas).dropDuplicates(["id"]).filter(col("numeroVotos") >= 10000)

---
* Converte o DataFrame Spark para um DynamicFrame, que é necessário para escrever com métodos do Glue.

* Escreve o resultado no S3 em formato Parquet compactado com Snappy, sem partições.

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
---
Informa ao Glue que o job foi finalizado com sucesso.

    job.commit()

[Versão completa do código](/Desafio/glue_job_csv.py)

3. Após desenvolver o código para os arquivos CSV, foi desenvolvido o seguinte código para fazer o mesmo com os arquivos JSON, porém, como eles já estão com as colunas certas, o código e mais simples e usa os mesmos conceitos.

Segue o código:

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

4. Após desenvolver os códigos e configurar os *Jobs* do **AWS Glue**, os códigos foram copiados para o *script* e é possível verificar suas execuções nas imagens a seguir:

![Job do CSV](../Evidencias/CsvJobSucess.webp)

![Job do JSON](../Evidencias/JsonJobSucess.webp)

5. Como as únicas execuções necessárias ja foram feitas, resta apenas verificar o resultado, então ao acessar o S3, podemos ver os arquivos no formato PARQUET como foi solicitado:

![CSV Parquet no S3](../Evidencias/CsvParquetOnS3.webp)

![JSON Parquet no S3](../Evidencias/JsonParquetOnS3.webp)

6. Após executar o *Job*, também foi preciso criar as tabelas para catalogar os dados para acessá-los externamente com o **AWS Athena**, para isso foram utilizados dois ***Crawlers***, um para os arquivos que anteriormente eram CSV e JSON, pode-se verificar a execução dos mesmos nas imagens a seguir:

![CSV Crawler](../Evidencias/CsvCrawler.webp)

![JSON Crawler](../Evidencias/JsonCrawler.webp)

7. Com as tabelas criadas, podemos acessar os dados utilizando o **AWS Athena**, segue as imagens:

![Select CSV no Athena](../Evidencias/AthenaSelectCSV.webp)

![Select JSON no AThena](../Evidencias/AthenaSelectJSON.webp)
