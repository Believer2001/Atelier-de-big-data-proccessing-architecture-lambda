<h1> ATELIER DE BIG DATA  :  </h1>

<h2> Implémentation d'une Architecture Lambda simplifiée avec Spark et Kafka </h2> 

<h3>Introduction</h3>

<p> L'architecture Lambda est une l'une architecture   les plus utilisées   en matière de Big data processing . Il permet de combiner les deux approchies de proccessing que sont le Bacth processing et le streaming proccessing. Par la combinaison des deux approches, les architure lambda permettent d'obtenir une performance  tres  interessante car elle garranting la rapidité avec le traitement temps réel , et l'exactitude des résultats qui sont  garantit par le  traitement bact qui est peformer que  des  lots de données  massives.<p>
<p>Cette architecture pésente entre les defis en matière de l'implémentation technique liée au deux approche qu'ils faut parvenir a faire cohabiter. Dans cet atelier pratique, nous allons proceder a la mise place d'une architecture Lambda en proceder couche par  couche  ( Batch Layer, speed Layer Serving Layer) afin de  demystifier cette commlexité et de  relever les defis techniques liées aux architeccture Lambda. </p>


### 1. Objectifs de l’atelier

À la fin de cet atelier, nous  serons capables de :
-  Expliquer les trois couches de l’architecture Lambda : Batch Layer, Speed Layer, Serving Layer.
-  Implémenter un traitement batch avec Spark pour calculer des agrégations sur des données historiques.
-  Implémenter un traitement streaming avec Spark Structured Streaming à partir d’un topic Kafka.
-  Fusionner les résultats batch et streaming dans une Serving Layer simple.
-  Discuter des limites de l’architecture Lambda (double pipeline, complexité).

### 2. Rappel théorique : architecture Lambda
L’architecture Lambda est composée de trois couches principales :
- Batch Layer

  - Traite toutes les données historiques.
  - Produit des résultats précis (batch views).
  - Exemple de technologies : HDFS + Spark Batch / Hadoop MapReduce.

- Speed Layer (Streaming Layer)

  - Traite les nouvelles données en temps réel.
  - Produit des résultats rapides mais potentiellement approximatifs.
  - Exemple de technologies : Kafka + Spark Structured Streaming / Flink.

- Serving Layer

  - Combine les résultats issus de la Batch Layer et de la Speed Layer.
  - Fournit une vue finale (serving view) aux applications clientes (API,dashboards, etc.).

Dans cet atelier, nous allons implémenter une version simplifiée de cette architecture avec :

-  Spark pour le batch et le streaming.
-  Kafka pour simuler un flux temps réel.
-  Des fichiers JSON pour jouer le rôle de la Serving Layer.

### 3. Pré-requis techniques

Pour réaliser cette atelier nous avons besoin des notions sur les technologies suivantes :
- Des notions de base sur:
  - Spark (DataFrames, spark-submit).
  - Kafka (topics, producteurs).
- Les systèmes de fichier distribué HDFS
- Docker et Docker Compose installés.

### 4. Structure du projet

Nous organisons  notre projet en suivant l'arborescence suivante :
```
atelier-lambda/
docker-compose.yml
app/
datasets/
transactions.json
batch_job.py
streaming_job.py
serving_layer.py
```

### 5. Dataset 

Pour le couche batch , nous allons utiliser des fichier jsons que nous allons stoker dans HDFS. la structure du fichier est le [transactions.json](./app/datasets/transactions.json) dont la structure est la suivante :

```
{"customer": "Ali", "amount": 120}
{"customer": "Sara", "amount": 90}
{"customer": "Ali", "amount": 200}
{"customer": "Mounir", "amount": 150}
{"customer": "Sara", "amount": 50}
.................................;
.............................
```

Ce dataset représente des transactions simples : un client et un montant.

### 6. Mise en place de l’environnement (Docker Compose)

Nous disposons du fichier [docker-compose.yml](./atelier-lambda/docker-compose.yml) qui est contient les differents conteneurs  dont nous avons besoin. Pour démarrer les conteneurs , nous utilisons la commande :

```Bash
docker compose up -d
```
Nous pouvons verifier  si les conteneurs ont été créer effectivement en utilisant la commande :

```Bash
docker ps
```

### 7. Batch Layer – Traitement des données historiques
Pour cette couche nous avons le fichier suivant :

[batch_job.py](./atelier-lambda/app/batch_job.py)

**Commande pour execution :**

- Execution depuis  le terminal du conteneur   executant spark master la machine hote d’exécution depuis la machine hôte :
```bash
docker exec -it spark spark-submit /app/batch_job.py
```
Cette partie  nous permet de comprendre le rôle de la Batch Layer.


### 8. Speed Layer – Traitement en temps réel avec Kafka + Spark Streaming

#### 8.1. Création du topic Kafka*

Dans le  terminal du conteneur **kafka** nous exécutons la   commande suivante pour créer  le topic **real-time-orders** :

```bash
docker exec -it kafka kafka-topics.sh \
--create --topic real-time-orders \
--bootstrap-server kafka:9092
Vérification :
docker exec -it kafka kafka-topics.sh \
--list --bootstrap-server kafka:9092
```


#### 8.2. Producteur Kafka (pour envoyer des événements en temps réel)
Dans le terminal du conteneur **kafka** toujours, nous produison des  transactions pour simuler le  streaming :

```bash
docker exec -it kafka kafka-console-producer.sh \
--topic real-time-orders \
--bootstrap-server kafka:9092
Puis taper à la main quelques messages JSON (un par ligne) :
{"customer":"Ali","amount":80}
{"customer":"Mounir","amount":200}
{"customer":"Sara","amount":40}
```



#### 8.3. Code Spark Streaming – app/streaming_job.py

Nous disposons le fichier suivant pour la couche streaming: [streaming_job.py](./atelier-lambda/app/streaming_job.py)

**Commande d’exécution :**
 Nous lançons le job de streaming avec la commande 
```bash
docker exec -it spark spark-submit /app/streaming_job.py
```
<p>
Pendant que ce  job tourne,  Nous renvoyons  des messages dans le produceur Kafka pour voir les agrégations évoluer en temps réel. L'Objectif est de  Comprendre la Speed Layer, de visualiser en direct l’effet des nouveaux événements sur les agrégations et de  Relier Spark Streaming et Kafka dans un pipeline temps réel.
</p>

### 9. Serving Layer – Fusion Batch + Streaming
Dans un système réel, la Serving Layer pourrait être une base NoSQL, une vue matérialisée, ou un service API qui combine plusieurs sources.
Ici, nous allons :

- Lire les résultats batch produits par batch_job.py.
- Simuler des résultats streaming (par exemple en venant d’une autre source).
- Fusionner les deux dans une structure Python.

Pour ce faire nous avons le ficher :
[serving_layer.py](./atelier-lambda/app/serving_layer.py)

Dans le conteneur  docker nous executons le sript python  suivant : 

```bash
docker exec -it spark python /app/serving_layer.py

```
L'objectif de mettre en relief le  rôle de la Serving Layer et de faire Faire comprendre que la couche Serving View combine précision (batch) et réactivité (streaming).

### 10. Récapitulatif de l'atelier

1. Expliquons le rôle de chaque couche :

- Batch:

- Speed:

- Serving:

2. Modifier batch_job.py pour n’inclure que les clients dont la somme des montants est supérieure à 200.
3. Modifier streaming_job.py pour ignorer les transactions dont amount < 100.
4. Adapter serving_layer.py pour écrire la vue finale dans un fichier JSON serving_view.json.
5. Question de réflexion : quelles sont, selon vous, les limites de cette architecture Lambda dans un système réel (maintenance, double code, coûts...) ?
6. Préparer un court paragraphe expliquant pourquoi des architectures comme Kappa ont été proposées par la suite.