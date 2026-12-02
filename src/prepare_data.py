"""Préparation des données (responsable : personne A).

À faire :
- lire enwiki.wikilink_graph.2018-03-01.csv.gz (TSV avec en-tête) depuis le bucket GCS ;
- ne garder que les colonnes utiles (page_id_from, page_id_to) ;
- écrire une seule fois le résultat en Parquet (un .gz ne peut pas être découpé) ;
- produire aussi un échantillon de 10 % pour les essais.
"""

import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, StringType


SCHEMA = StructType([
    StructField("page_id_from", LongType(), True),
    StructField("page_title_from", StringType(), True),
    StructField("page_id_to", LongType(), True),
    StructField("page_title_to", StringType(), True),
  ])


def read_raw(spark, path):
    """Lit le fichier TSV de WikiLinkGraphs (compressé .gz ou non)."""
    return (spark.read
            .option("sep", "\t")
            .option("header", True)
            .option("quote", "")
            .option("mode", "DROPMALFORMED")
            .schema(SCHEMA)
            .csv(path))

def to_links(raw):
    """Garde seulement les deux identifiants, renommés src et dst."""
    return (raw.select(F.col("page_id_from").alias("src"),
                       F.col("page_id_to").alias("dst"))
               .where(F.col("src").isNotNull() & F.col("dst").isNotNull()))


def to_titles(raw):
    """Table id -> titre, une ligne par page, sans doublon."""
    depart = raw.select(F.col("page_id_from").alias("id"),
                        F.col("page_title_from").alias("title"))
    arrivee = raw.select(F.col("page_id_to").alias("id"),
                         F.col("page_title_to").alias("title"))
    return (depart.union(arrivee)
                  .where(F.col("id").isNotNull())
                  .dropDuplicates(["id"]))


def main():
    # 1. Lire les options données au script
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--partitions", type=int, default=64)
    args = parser.parse_args()
    out = args.output.rstrip("/")

    # 2. Démarrer Spark
    spark = SparkSession.builder.appName("prepare-data").getOrCreate()
    t0 = time.time()

    # 3. Lire le .gz (une seule fois)
    raw = read_raw(spark, args.input)

    # 4. links.parquet
    t = time.time()
    to_links(raw).repartition(args.partitions) \
        .write.mode("overwrite").parquet(f"{out}/links.parquet")
    print(f"links.parquet écrit en {time.time() - t:.1f} s")

    # 5. titles.parquet
    t = time.time()
    to_titles(raw).write.mode("overwrite").parquet(f"{out}/titles.parquet")
    print(f"titles.parquet écrit en {time.time() - t:.1f} s")

    # 6. links_10pct.parquet (relu depuis le Parquet : rapide)
    t = time.time()
    links = spark.read.parquet(f"{out}/links.parquet")
    links.sample(fraction=0.1, seed=42) \
        .write.mode("overwrite").parquet(f"{out}/links_10pct.parquet")
    print(f"links_10pct.parquet écrit en {time.time() - t:.1f} s")

    # 7. Quelques chiffres pour vérifier
    print("Nombre de liens :", links.count())
    print("Liens sortants de Nantes :", links.where(F.col("src") == 67453).count())
    print(f"Temps total : {time.time() - t0:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()