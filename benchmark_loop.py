import time
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("BenchmarkResiliencia") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n========== TESTE DE RESILIENCIA ==========")

resultados = []

for i in range(6):
    t0 = time.time()
    df = spark.read.parquet("hdfs://namenode:9000/dados/vendas_parquet")
    n = df.count()
    tempo = time.time() - t0
    resultados.append(tempo)
    print(f"Rodada {i+1}: {n} registros | {tempo:.3f}s")
    time.sleep(8)

print("\n========== RESULTADO ==========")
media_normal = (resultados[0] + resultados[1]) / 2
media_falha  = (resultados[2] + resultados[3]) / 2
media_restore= (resultados[4] + resultados[5]) / 2

print(f"Cluster completo (rodadas 1-2): {media_normal:.3f}s de media")
print(f"Com no em falha (rodadas 3-4):  {media_falha:.3f}s de media")
print(f"Apos restauracao (rodadas 5-6): {media_restore:.3f}s de media")
print(f"Impacto da falha: +{((media_falha - media_normal) / media_normal * 100):.1f}%")

spark.stop()
print("\nTeste concluido!")