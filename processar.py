import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, round as spark_round

spark = SparkSession.builder \
    .appName("VendasBigData") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n========== LENDO CSV ==========")
t0 = time.time()
df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("hdfs://namenode:9000/dados/dados_vendas.csv")
df = df.withColumn("total", spark_round(col("preco") * col("quantidade"), 2))
df.show(5)
print(f"Tempo de leitura: {time.time()-t0:.2f}s")
print(f"Total de registros: {df.count()}")

print("\n========== CONVERTENDO PARA JSON ==========")
t0 = time.time()
df.write.mode("overwrite").json("hdfs://namenode:9000/dados/vendas_json")
print(f"JSON salvo em: {time.time()-t0:.2f}s")

print("\n========== CONVERTENDO PARA PARQUET ==========")
t0 = time.time()
df.write.mode("overwrite").parquet("hdfs://namenode:9000/dados/vendas_parquet")
print(f"Parquet salvo em: {time.time()-t0:.2f}s")

print("\n========== BENCHMARK DOS 3 FORMATOS ==========")
formatos = [
    ("CSV",     "hdfs://namenode:9000/dados/dados_vendas.csv"),
    ("JSON",    "hdfs://namenode:9000/dados/vendas_json"),
    ("Parquet", "hdfs://namenode:9000/dados/vendas_parquet"),
]
for fmt, path in formatos:
    t0 = time.time()
    if fmt == "CSV":
        tmp = spark.read.option("header","true").option("inferSchema","true").csv(path)
    elif fmt == "JSON":
        tmp = spark.read.json(path)
    else:
        tmp = spark.read.parquet(path)
    n = tmp.count()
    print(f"[{fmt:7}] {n} registros | {time.time()-t0:.3f}s")

print("\n========== RECEITA POR CATEGORIA ==========")
df.groupBy("categoria") \
  .agg(spark_round(spark_sum("total"), 2).alias("receita_total")) \
  .orderBy("receita_total", ascending=False) \
  .show()

spark.stop()
print("Processamento concluido!")