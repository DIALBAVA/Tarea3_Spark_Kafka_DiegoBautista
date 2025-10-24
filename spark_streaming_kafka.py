from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split

# Crear sesión de Spark con soporte para Kafka
spark = SparkSession.builder \
    .appName("Tarea3_SparkStreaming") \
    .getOrCreate()

# Leer datos del topic de Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "prueba_tarea3") \
    .load()

# Convertir los mensajes de binario a texto
mensajes = df.selectExpr("CAST(value AS STRING)")

# Procesar los mensajes en palabras individuales
palabras = mensajes.select(explode(split(mensajes.value, " ")).alias("palabra"))

# Contar la frecuencia de cada palabra
conteo_palabras = palabras.groupBy("palabra").count()

# Mostrar los resultados en consola
consulta = conteo_palabras.writeStream \
    .outputMode("complete") \
    .format("console") \
    .trigger(processingTime="30 seconds") \
    .start()

consulta.awaitTermination()