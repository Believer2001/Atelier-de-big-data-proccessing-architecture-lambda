from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum
from pyspark.sql.types import StructType, StringType, IntegerType

# Création d'une session Spark pour le traitement en streaming
# L'application est nommée "SpeedLayer"
spark = SparkSession.builder.appName("SpeedLayer").getOrCreate()

# Définition du schéma des messages JSON qui arrivent depuis Kafka
# Chaque message va contenir : {"customer": "Ali", "amount": 120}
schema = StructType() \
    .add("customer", StringType()) \
    .add("amount", IntegerType())

# Lecture d'un flux Kafka en temps réel
# - format("kafka") : source = Kafka
# - kafka.bootstrap.servers : adresse du broker Kafka
# - subscribe : nom du topic Kafka à lire
df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "real-time-orders") \
    .load()

# L'étape suivante serait d'appliquer le schéma aux données lues
# df_parsed = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# Après avoir généré le code demandé, on arrête la session
# spark.stop() # Commenté car des opérations de streaming suivraient