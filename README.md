# Detección de Fraude en Tiempo Real con Apache Spark y Kafka

Este proyecto es una implementación de un pipeline de datos de Big Data para analizar transacciones de tarjetas de crédito y detectar posibles fraudes. La solución utiliza Apache Kafka para la ingesta de datos en tiempo real y Apache Spark (con Spark Streaming) para el procesamiento y análisis.

## Descripción del Problema

El fraude con tarjetas de crédito es un problema masivo que requiere el análisis de millones de transacciones. Este proyecto aborda el desafío de procesar un flujo constante de datos para identificar patrones y estadísticas en tiempo real, utilizando un conjunto de datos público de Kaggle que está altamente desbalanceado (solo el 0.172% de las transacciones son fraudulentas).

## Arquitectura de la Solución

El flujo de datos sigue la siguiente arquitectura:

**`creditcard.csv` → Productor Python → Topic de Kafka → Spark Streaming → Análisis en Consola**

1.  **Productor (`kafka_producer_fraud.py`):** Simula un stream en vivo leyendo el dataset histórico y enviando cada transacción como un mensaje JSON al topic de Kafka.
2.  **Kafka (`fraud_transactions` topic):** Actúa como un bus de mensajería distribuido, desacoplando al productor del consumidor.
3.  **Consumidor (`spark_streaming_consumer_fraud.py`):** Consume los datos del topic en micro-lotes, realiza agregaciones (conteo de fraudes, monto promedio) en ventanas de tiempo y muestra los resultados en la consola.

## Componentes del Código

*   `batch_analysis.py`: Un script de Spark para realizar un análisis exploratorio inicial sobre el dataset completo en modo batch.
*   `kafka_producer_fraud.py`: Script de Python que lee el archivo CSV y envía los datos a Kafka.
*   `spark_streaming_consumer_fraud.py`: Aplicación Spark Streaming que consume los datos de Kafka y realiza el análisis en tiempo real.

## Instrucciones para la Ejecución

**Prerrequisitos:**
*   Una máquina virtual con Apache Spark y Apache Kafka instalados y configurados.
*   Python 3 con las librerías `pandas` y `kafka-python`.

**Pasos:**
1.  Colocar el dataset `creditcard.csv` en el directorio de inicio de la VM.
2.  Iniciar los servicios de Zookeeper y Kafka en el orden correcto.
3.  (Si es la primera vez) Crear el topic de Kafka:
    ```bash
    /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic fraud_transactions
    ```
4.  **Abrir dos terminales.**
5.  **En la Terminal 1,** iniciar el consumidor de Spark Streaming:
    ```bash
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_streaming_consumer_fraud.py
    ```
6.  **En la Terminal 2,** iniciar el productor para comenzar a enviar datos:
    ```bash
    python3 kafka_producer_fraud.py
    ```
7.  Observar los resultados del análisis en tiempo real en la Terminal 1.