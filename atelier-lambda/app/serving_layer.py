from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum, expr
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

# Les messages Kafka sont au format binaire (bytes) dans la colonne "value".
# On convertit la colonne "value" en STRING, puis on parse le JSON selon le schéma défini.
json_df = df.select(expr("CAST(value AS STRING) as json")) \
    .select(from_json(col("json"), schema).alias("data")) \
    .select("data.*")

# -----------------
# Agrégation en streaming (Fenêtre coulissante) :
# -----------------
# - groupBy("customer") : regrouper les événements par client
# - agg(sum("amount")) : accumulation des montants reçus en temps réel
agg = json_df.groupBy("customer").agg(sum("amount").alias("total"))

# --------------------------------
# Définition de la requête de streaming :
# --------------------------------
# - outputMode("complete") : affiche la vue globale (tous les totaux à jour) à chaque intervalle.
# - format("console") : affiche dans le terminal (pour le TP/test rapide)
query = agg.writeStream.outputMode("complete") \
    .format("console") \
    .start()

# La requête reste active tant que l'application tourne
query.awaitTermination()