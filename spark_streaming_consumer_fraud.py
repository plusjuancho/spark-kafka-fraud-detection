from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, sum, count
from pyspark.sql.types import StructType, StructField, DoubleType, IntegerType, TimestampType

# Definir el esquema de los datos JSON que llegan desde Kafka
# Coincide con las columnas de creditcard.csv
schema = StructType([
    StructField("Time", DoubleType()),
    StructField("V1", DoubleType()), StructField("V2", DoubleType()),
    StructField("V3", DoubleType()), StructField("V4", DoubleType()),
    StructField("V5", DoubleType()), StructField("V6", DoubleType()),
    StructField("V7", DoubleType()), StructField("V8", DoubleType()),
    StructField("V9", DoubleType()), StructField("V10", DoubleType()),
    StructField("V11", DoubleType()), StructField("V12", DoubleType()),
    StructField("V13", DoubleType()), StructField("V14", DoubleType()),
    StructField("V15", DoubleType()), StructField("V16", DoubleType()),
    StructField("V17", DoubleType()), StructField("V18", DoubleType()),
    StructField("V19", DoubleType()), StructField("V20", DoubleType()),
    StructField("V21", DoubleType()), StructField("V22", DoubleType()),
    StructField("V23", DoubleType()), StructField("V24", DoubleType()),
    StructField("V25", DoubleType()), StructField("V26", DoubleType()),
    StructField("V27", DoubleType()), StructField("V28", DoubleType()),
    StructField("Amount", DoubleType()),
    StructField("Class", IntegerType()) # 0 para no fraude, 1 para fraude
])

# Crear una sesión de Spark
spark = SparkSession.builder \
    .appName("FraudDetectionStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Configurar el lector de streaming desde el topic 'fraud_transactions' de Kafka
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "fraud_transactions") \
    .load()

# Parsear los datos JSON que vienen en la columna 'value'
parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# Añadir una columna de timestamp para el windowing
# Usaremos la columna 'Time' como un pseudo-timestamp, convirtiéndola a un formato que Spark entienda.
# NOTA: En un sistema real, se usaría un timestamp de evento real.
timed_df = parsed_df.withColumn("timestamp", (col("Time") / 1000).cast(TimestampType()))

# Calcular estadísticas en una ventana de tiempo de 30 segundos
windowed_stats = timed_df \
    .groupBy(window(col("timestamp"), "30 seconds")) \
    .agg(
        count("*").alias("total_transactions"),
        avg("Amount").alias("average_amount"),
        sum("Class").alias("fraudulent_transactions_count"),
        sum(col("Amount")).alias("total_amount_in_window")
    )

# Escribir los resultados en la consola
query = windowed_stats \
    .writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()