# Image Spark commune aux services master, workers et Jupyter.
# Base : Spark 3.5.1 officiel (Hadoop 3.3.4, Scala 2.12)
FROM apache/spark:3.5.1

USER root

# ---------------------------------------------------------------------------
# Outils Python (Jupyter + client Kafka + boto3 pour MinIO)
# ---------------------------------------------------------------------------
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3-pip curl procps \
 && (pip3 install --no-cache-dir jupyterlab kafka-python boto3 \
     || pip3 install --no-cache-dir --break-system-packages jupyterlab kafka-python boto3) \
 && rm -rf /var/lib/apt/lists/*

# ---------------------------------------------------------------------------
# JARs additionnels (téléchargés depuis Maven Central)
#   - GraphFrames  : analyse de graphes (Partie 4)
#   - Delta Lake   : tables transactionnelles (Partie 6 / démonstration)
#   - Hadoop AWS   : connecteur S3A vers MinIO
# ---------------------------------------------------------------------------
ADD https://repos.spark-packages.org/graphframes/graphframes/0.8.3-spark3.5-s_2.12/graphframes-0.8.3-spark3.5-s_2.12.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
# Le bundle AWS est volumineux (~280 Mo) : curl avec relances pour résister
# aux coupures réseau pendant le build.
RUN curl -fSL --retry 8 --retry-delay 5 --retry-connrefused --connect-timeout 30 \
      -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
 || curl -fSL --retry 10 --retry-delay 10 --connect-timeout 30 \
      -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
 && ls -lh /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar

# ---------------------------------------------------------------------------
# Connecteur Kafka pour Structured Streaming (Parties 5 et 6)
#   - spark-sql-kafka-0-10 : source/sink Kafka
#   - spark-token-provider-kafka-0-10 : délégation de tokens (sécurité)
#   - kafka-clients + commons-pool2 : dépendances runtime
# ---------------------------------------------------------------------------
RUN curl -fSL --retry 8 --retry-delay 5 --retry-connrefused --connect-timeout 30 \
      -o /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.1.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
  && curl -fSL --retry 8 --retry-delay 5 --retry-connrefused --connect-timeout 30 \
      -o /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
      https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
  && curl -fSL --retry 8 --retry-delay 5 --retry-connrefused --connect-timeout 30 \
      -o /opt/spark/jars/kafka-clients-3.4.1.jar \
      https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
  && curl -fSL --retry 8 --retry-delay 5 --retry-connrefused --connect-timeout 30 \
      -o /opt/spark/jars/commons-pool2-2.11.1.jar \
      https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
  && ls -lh /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.1.jar \
            /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
            /opt/spark/jars/kafka-clients-3.4.1.jar \
            /opt/spark/jars/commons-pool2-2.11.1.jar

# NumPy est requis par pyspark.ml, lui-même importé par GraphFrames (Pregel).
# Couche séparée : une modification des dépendances Python ne réinvalide pas
# le téléchargement des JARs ci-dessus.
RUN (pip3 install --no-cache-dir numpy \
     || pip3 install --no-cache-dir --break-system-packages numpy)

# GraphFrames contient aussi le module Python `graphframes/` à la racine du JAR.
# On l'extrait dans le répertoire Python de Spark (plutôt que de dépendre du
# zipimport) pour que `from graphframes import GraphFrame` fonctionne partout.
RUN python3 -c "import zipfile; zipfile.ZipFile('/opt/spark/jars/graphframes-0.8.3-spark3.5-s_2.12.jar').extractall('/tmp/gf')" \
 && mv /tmp/gf/graphframes /opt/spark/python/lib/ \
 && rm -rf /tmp/gf

# Configuration Spark par défaut (master, S3A, Delta, event log)
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY log4j2.properties /opt/spark/conf/log4j2.properties

# Répertoires de travail
RUN mkdir -p /opt/workspace /opt/spark-events \
 && chmod -R 777 /opt/workspace /opt/spark-events

# GraphFrames contient aussi le module Python `graphframes/` à la racine du JAR.
# On l'ajoute au PYTHONPATH pour que `from graphframes import GraphFrame`
# fonctionne côté driver (en plus du classpath JVM).
# On conserve les chemins PySpark/py4j de l'image de base : spark-submit les
# ajoute lui-même, mais ce PYTHONPATH explicite rend aussi `python3` utilisable.
ENV PYTHONPATH="/opt/spark/jars/graphframes-0.8.3-spark3.5-s_2.12.jar:/opt/spark/python:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip"

WORKDIR /opt/workspace

# On reste root dans le conteneur pour éviter les problèmes de permissions
# sur les volumes montés depuis Windows.
USER root
