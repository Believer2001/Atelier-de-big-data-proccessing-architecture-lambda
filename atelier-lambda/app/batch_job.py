from pyspark.sql import SparkSession

# Création d'une session Spark : point d'entrée pour utiliser l'API Spark
# L'application est nommée "BatchLambda"
spark = SparkSession.builder.appName("BatchLambda").getOrCreate()

# Lecture du dataset JSON en mode batch (données historiques)
# Dans une vraie architecture Lambda, ces données seraient stockées dans HDFS.
# Le chemin ici est un exemple (assurez-vous que le fichier 'transactions.json' existe ou adaptez le chemin).
df = spark.read.json("/app/datasets/transactions.json")

# -----------------
# Agrégation batch :
# -----------------
# - groupBy("customer") : regrouper les lignes par identifiant de client
# - sum("amount") : calculer le total des montants dépensés par chaque client
result = df.groupBy("customer").sum("amount")

# Renommer la colonne de somme pour plus de clarté
result = result.withColumnRenamed("sum(amount)", "total_amount")

# --------------------------------
# Écriture des résultats dans une "Batch View"
# --------------------------------
# - mode("overwrite") : écrase l'ancien résultat à chaque exécution du batch.
# - format JSON : simple à lire dans d'autres traitements.
result.write.mode("overwrite").json("/app/batch_output")

# Arrêt propre de la session Spark
spark.stop()