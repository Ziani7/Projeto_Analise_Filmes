from pyspark.sql.functions import lower, regexp_replace, split, explode, col

text_file = spark.read.text("meusarquivos/README.md")

cleaned = text_file.filter(col("value") != "") \
    .select(lower(col("value")).alias("line")) \
    .select(regexp_replace("line", r"[^\w\s]", "").alias("line"))

words = cleaned.select(explode(split(col("line"), r"\s+")).alias("word"))

filtered_words = words.filter(col("word") != "")

word_counts = filtered_words.groupBy("word").count()

word_counts.orderBy(col("count").desc()).show(20, truncate=False)
