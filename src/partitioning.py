"""Co-partitionnement et coupure de la lignée (responsable : Alexis).

Objectif du sujet : un seul shuffle (Exchange) par itération, celui du
regroupement des contributions par page de destination (groupBy("dst")).
La jointure liens ⨝ rangs (src = id) ne doit provoquer aucun shuffle.

Idée (diapos 47-48 et 77 du cours) : si les deux tables sont rangées avec
la même clé de hachage et le même nombre de partitions P, la partition i
des liens ne rencontre que la partition i des rangs : la jointure se fait
sur place, sans rien envoyer sur le réseau.
"""

from pyspark.sql import DataFrame, SparkSession


def configure_spark(spark: SparkSession, partitions: int) -> None:
    """Règle Spark pour que le co-partitionnement tienne à chaque itération.

    - shuffle.partitions = P : le groupBy("dst") produit des rangs déjà
      rangés en P partitions, comme les liens ; l'itération suivante peut
      donc les joindre sans shuffle.
    - AQE désactivée : sinon elle fusionne des partitions après un shuffle
      (AQEShuffleRead coalesced) et Spark ne sait plus comment les rangs
      sont rangés : il ajoute deux shuffles par itération.
    - Broadcast désactivé : sur un petit graphe, Spark enverrait la table
      des rangs entière à chaque tâche (pas de shuffle du tout), ce qui
      fausse la preuve. Sur Wikipédia, la table est trop grosse de toute façon.
    """
    spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")


def partition_links(links: DataFrame, partitions: int) -> DataFrame:
    """Range les liens par page source, en P partitions, et les garde en mémoire.

    C'est le seul shuffle des liens de tout le calcul : il a lieu une fois,
    avant la boucle. Ensuite les liens ne bougent plus.
    """
    return links.repartition(partitions, "src").cache()


def partition_ranks(ranks: DataFrame, partitions: int) -> DataFrame:
    """Range les rangs par id, avec le même P que les liens."""
    return ranks.repartition(partitions, "id")


def cut_lineage(df: DataFrame) -> DataFrame:
    """Coupe la lignée : garde les valeurs calculées, oublie la recette.

    Sans ça, le plan de l'itération 20 contiendrait les 19 précédentes.
    localCheckpoint() garde aussi le partitionnement (vérifié par
    count_shuffles dans les tests), contrairement à une relecture depuis
    un fichier.
    """
    return df.localCheckpoint()


def count_shuffles(df: DataFrame) -> int:
    """Nombre de shuffles (Exchange) dans le plan de `df`, hors tables en cache.

    Les Exchange sous une InMemoryRelation ont servi à construire une table
    mise en cache : ils ont eu lieu une seule fois, avant la boucle, et ne
    coûtent rien à chaque itération.
    """
    plan = df._jdf.queryExecution().executedPlan().toString()
    total, cache_indent = 0, None
    for line in plan.split("\n"):
        indent = len(line) - len(line.lstrip(" :+-"))
        if cache_indent is not None and indent <= cache_indent:
            cache_indent = None
        if "InMemoryRelation" in line:
            cache_indent = indent
        elif cache_indent is None and "Exchange" in line:
            total += 1
    return total
