# Desafio

Nesta *Sprint* o desafio consistia em utilizar os dados provenientes da camada "***Trusted***" e criar um modelo dimensional para aplicarmos as análises previamente definida, além disso, os dados também precisariam ser salvos em uma nova camada ***Refined*** do ***Data Lake***.

# Etapas

1. A primeira etapa foi o desenvolvimento do modelo dimensional, portanto, foi utilizado o site [dbdiagram.io](https://dbdiagram.io/) para realizar a modelagem. 
Segue a imagem do modelo dimensional:

![Modelo Dimensional](../Evidencias/modeloDimensional.webp)

 A tabela fato Fato_Filme concentra as métricas quantitativas relevantes para análise, como *budget, revenue, runtime, popularity, vote_average, vote_count* e retorno_financeiro (*revenue/budget*). Ela referencia as dimensões por chaves estrangeiras: id_filme e id_data_lancamento.

As dimensões são:

* Dim_Filme: contém informações descritivas do filme, como title e generos. A PK é id_filme.

* Dim_Tempo: descreve datas de lançamento, com ano, mês, dia e década, permitindo análises temporais por diferentes granularidades. A PK é id_data (formato AAAAMMDD).

Nesse modelo, a tabela fato está no centro, e as dimensões conectam-se a ela diretamente, sem relações N:N entre dimensões, caracterizando o ***star schema*** clássico. Essa estrutura facilita consultas de agregação, correlação e análise multivariada, como avaliar quais fatores mais influenciam a nota média de um filme, proposta principal da análise definida.

2. A segunda etapa foi a criação do ***job*** para criar a tabela **Dimensão Filme**, que foi criada através do seguinte código:

O código importa as bibliotecas necessárias do PySpark e do AWS Glue, lê os argumentos do job (JOB_NAME), cria o contexto do Spark e do Glue, e inicializa o job:

    import sys
    from datetime import datetime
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

---

Define o caminho de origem no S3, o caminho de saída atualizado com a data de execução, o database e tabela do Glue Catalog, e a coluna de partição:

    SOURCE_PATH = "s3://data-lake-do-murilo/Trusted/TMDB/PARQUET/2025/08/08/"
    OUTPUT_BASE = f"s3://data-lake-do-murilo/Refined/TMDB/PARQUET/{datetime.today().strftime('%Y/%m/%d')}/dim_filme/"
    GLUE_DATABASE = "tmdb_refined"
    GLUE_TABLE = "dim_filme"
    PARTITION_COL = "ano_lancamento"

---

Lê todos os arquivos .parquet da pasta de origem usando Spark DataFrame:

    df = spark.read.parquet(SOURCE_PATH)

---

Cria a dimensão de filmes convertendo a data de lançamento, extraindo o ano para partição, concatenando os gêneros em uma string, renomeando colunas e removendo duplicatas:

    df_dim = (
        df
        .withColumn("release_date_parsed", to_date  (col("release_date"), "yyyy-MM-dd"))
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

---

Converte o DataFrame para DynamicFrame para compatibilidade com Glue, configura o sink para gravar em S3 particionado, atualizar o Glue Catalog e usar compressão:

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
    sink.setFormat("glueparquet")
    sink.writeFrame(dyf)

---

Comita o job para finalizar a execução no Glue:

    job.commit()

---

3. Após criar o primeiro ***job***, o código foi facilmente replicado para as outras tabelas como apresentado a seguir:

### Código de criação da dimensão tempo:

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

### Código de criação da Fato Filmes:

    import sys
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from pyspark.sql.functions import to_date, year, month, dayofmonth, when, col, floor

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
        # evitar divisão por zero ou null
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

    from awsglue.dynamicframe import DynamicFrame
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

4. Após desenvolver os códigos foi criado o *job* para executar os *scripts*, e após executá-lo, podemos fazer as verificações para conferir se não houveram erros.

![Job fim_filme](../Evidencias/job_dim_filme.webp)

Como podemos ver o *job* foi finalizado, então podemos verificar o *bucket* para conferir se os dados foram inseridos corretamente.

![Tabelas no S3](../Evidencias/s3_tabelas.webp)

Podemos ver que as tabelas foram criadas, então podemos verificar as partições:

![Partições das tabelas](../Evidencias/s3_particoes.webp)

Podemos ver que as partições foram criadas corretamente, então podemos verificar os arquivos:

![Arquivos nas partições](../Evidencias/s3_parquet.webp)

5. Podemos ver que os arquivos foram criados corretamente, então podemos verificar as tabelas no Glue Catalog:

![Tabela Dimensão Filme](../Evidencias/table_dim_filme.webp)

6. Podemos ver que a tabela foi criada corretamente, então podemos fazer algumas queries para verificar se os dados estão corretos:

![Query Dimensão Filmes](../Evidencias/query_dim_filmes.webp)

![Query Dimensão Tempo](../Evidencias/query_dim_tempo.webp)

![Query Fato Filme](../Evidencias/query_fato_filme.webp)

Após a execução dos *jobs* verifiquei que as pastas no *S3* não estavam organizadas de forma ideal, então alterei a estrutura manualmente, o que fez com que as tabelas estivessem com o *source* incorreto, portanto foram executados *crawlers* posteriormente para repopular as tabelas novamente como no exemplo:

![Crawler Dimensão Filme](../Evidencias/crawler_dim_filmes.webp)











