"""PageRank et PageRank personnalisé (PPR) en PySpark DataFrame.

Formule de l'énoncé, pour chaque page p et à chaque itération :
    r(p) <- (1 - d) * v(p) + d * (somme sur u->p de r(u) / deg(u) + v(p) * D)
avec d = 0,85 et D = somme des rangs des pages sans lien sortant.

- PageRank classique : v(p) = 1/N pour toutes les pages.
- PPR depuis une page source : v(source) = 1, v(p) = 0 sinon.
On part de r = v ; la somme des rangs reste égale à 1.

Usage :
    spark-submit src/pagerank.py --links gs://.../links.parquet \
        --titles gs://.../titles.parquet --output gs://.../results
"""

import argparse
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from partitioning import configure_spark

NANTES = 67453


def pagerank(links: DataFrame, d: float = 0.85, iterations: int = 20,
             source: int = None, check_sum: bool = False,
             verbose: bool = False, explain: bool = False) -> DataFrame:
    """Calcule le PageRank (source=None) ou le PPR depuis `source`.

    links : DataFrame avec les colonnes src (long) et dst (long).
    Renvoie un DataFrame avec les colonnes id (long) et rank (double).
    explain=True affiche le plan de la 1re itération (preuve du README).
    """
    links = links.select("src", "dst")

    # Toutes les pages : celles qui ont un lien sortant ET celles qui en reçoivent.
    pages = (links.select(F.col("src").alias("id"))
             .union(links.select(F.col("dst").alias("id")))
             .distinct())
    n = pages.count()

    # v : où vont les bonus. Fixé une fois, ne change jamais.
    if source is None:
        ranks = pages.withColumn("v", F.lit(1.0 / n))
    else:
        if pages.filter(F.col("id") == source).count() == 0:
            raise ValueError(f"La page source {source} n'est pas dans le graphe.")
        ranks = pages.withColumn(
            "v", F.when(F.col("id") == source, 1.0).otherwise(0.0))

    # Départ : r = v.
    ranks = ranks.withColumn("rank", F.col("v")).localCheckpoint()

    # deg(u) : nombre de liens sortants. Il ne change pas d'une itération à
    # l'autre, donc on le joint une seule fois aux liens et on garde le résultat.
    degrees = links.groupBy("src").count()
    links_deg = links.join(degrees, "src").cache()

    for i in range(iterations):
        start = time.time()

        # 1. Chaque lien u -> p transporte r(u) / deg(u).
        #    Jointure liens ⨝ rangs sur src = id (ne doit pas provoquer de shuffle).
        t = links_deg.join(ranks, F.col("src") == F.col("id"))
        contribs = t.withColumn("contrib", F.col("rank") / F.col("count"))

        # 2. Chaque page additionne ce qu'elle reçoit (le seul shuffle voulu).
        received = contribs.groupBy("dst").agg(F.sum("contrib").alias("recu"))

        # 3. D = somme des rangs des pages sans lien sortant.
        D = (ranks.join(degrees, F.col("id") == F.col("src"), "left_anti")
             .agg(F.sum("rank")).first()[0]) or 0.0

        # 4. La formule. Les pages qui ne reçoivent rien ont recu = 0.
        ranks = (ranks.join(received, F.col("id") == F.col("dst"), "left")
                 .withColumn("recu", F.coalesce(F.col("recu"), F.lit(0.0)))
                 .withColumn("rank", (1 - d) * F.col("v")
                             + d * (F.col("recu") + F.col("v") * D))
                 .select("id", "rank", "v"))

        if explain and i == 0:
            ranks.explain()

        # 5. Couper la lignée : on garde les nombres, pas la recette.
        ranks = ranks.localCheckpoint()

        if check_sum:
            total = ranks.agg(F.sum("rank")).first()[0]
            assert abs(total - 1.0) < 1e-6, f"itération {i + 1} : somme = {total}"
        if verbose:
            print(f"itération {i + 1} : {time.time() - start:.2f} s")

    links_deg.unpersist()
    return ranks.select("id", "rank")


def top_with_titles(ranks: DataFrame, titles: DataFrame, k: int = 20,
                    col: str = "rank") -> DataFrame:
    """Les k meilleures pages selon `col`, avec leur titre."""
    return (ranks.orderBy(F.desc(col)).limit(k)
            .join(titles, "id", "left")
            .orderBy(F.desc(col)))


def ratio(pr: DataFrame, ppr: DataFrame, min_ppr: float) -> DataFrame:
    """Rapport PPR / PR, en écartant les pages dont le PPR est < min_ppr.

    Sans seuil, une page presque jamais visitée peut avoir un rapport énorme
    par hasard (un tout petit nombre divisé par un tout petit nombre).
    """
    return (ppr.withColumnRenamed("rank", "ppr")
            .join(pr.withColumnRenamed("rank", "pr"), "id")
            .filter(F.col("ppr") >= min_ppr)
            .withColumn("ratio", F.col("ppr") / F.col("pr")))


def main():
    parser = argparse.ArgumentParser(description="PageRank et PPR sur Wikipédia")
    parser.add_argument("--links", required=True, help="links.parquet (src, dst)")
    parser.add_argument("--titles", required=True, help="titles.parquet (id, title)")
    parser.add_argument("--output", required=True, help="dossier de sortie")
    parser.add_argument("--source", type=int, default=NANTES)
    parser.add_argument("--iterations", type=int, default=20)
    parser.add_argument("--min-ppr", type=float, default=1e-6)
    parser.add_argument("--partitions", type=int, default=64,
                        help="nombre de partitions des liens et des rangs")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("pagerank-wikipedia").getOrCreate()
    # AQE désactivée et même nombre de partitions partout : 1 shuffle par itération.
    configure_spark(spark, args.partitions)
    links = spark.read.parquet(args.links)
    titles = spark.read.parquet(args.titles)

    print("== PageRank classique ==")
    pr = pagerank(links, iterations=args.iterations, verbose=True,
                  explain=True)
    pr.write.mode("overwrite").parquet(f"{args.output}/pr.parquet")

    print("== PageRank personnalisé ==")
    ppr = pagerank(links, iterations=args.iterations, source=args.source,
                   verbose=True)
    ppr.write.mode("overwrite").parquet(f"{args.output}/ppr.parquet")

    pr = spark.read.parquet(f"{args.output}/pr.parquet")
    ppr = spark.read.parquet(f"{args.output}/ppr.parquet")

    print("== Top 20 PageRank ==")
    top_with_titles(pr, titles).show(20, truncate=False)
    print("== Top 20 PPR ==")
    top_with_titles(ppr, titles).show(20, truncate=False)
    print(f"== Top 20 PPR / PR (PPR >= {args.min_ppr}) ==")
    top_with_titles(ratio(pr, ppr, args.min_ppr), titles, col="ratio") \
        .show(20, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
