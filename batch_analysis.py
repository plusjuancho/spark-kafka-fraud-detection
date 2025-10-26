from pyspark.sql import SparkSession
from pyspark.sql.functions import col

if __name__ == "__main__":
    # Crear una sesión de Spark
    spark = SparkSession.builder \
        .appName("CreditCardBatchAnalysis") \
        .getOrCreate()

    # 1. Cargar el conjunto de datos
    # Asegúrate de que la ruta al archivo 'creditcard.csv' sea correcta
    try:
        df = spark.read.csv("creditcard.csv", header=True, inferSchema=True)
    except Exception as e:
        print("Error al leer el archivo. Asegúrate de que 'creditcard.csv' está en el directorio correcto.")
        print(e)
        spark.stop()
        exit()

    print("El conjunto de datos se ha cargado correctamente.")
    print("Esquema de los datos:")
    df.printSchema()

    # 2. Realizar análisis exploratorio (EDA)
    print("Análisis exploratorio básico:")
    # Contar el número total de transacciones
    total_transactions = df.count()
    print(f"Número total de transacciones: {total_transactions}")

    # Contar transacciones por clase (0: No Fraude, 1: Fraude)
    print("Distribución de clases (Fraude vs. No Fraude):")
    class_distribution = df.groupBy("Class").count()
    class_distribution.show()

    # 3. Almacenar los resultados procesados
    # Guardaremos el resultado del conteo en un archivo CSV
    # El directorio 'batch_results' se creará si no existe
    print("Guardando el resultado del análisis en la carpeta 'batch_results'...")
    class_distribution.write.csv("batch_results", header=True, mode="overwrite")

    print("Análisis en batch completado con éxito.")

    # Detener la sesión de Spark
    spark.stop()