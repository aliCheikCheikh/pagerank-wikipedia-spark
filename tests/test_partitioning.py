"""Tests de src/partitioning.py : un seul shuffle par itération.

On rejoue l'itération de src/pagerank.py avec nos fonctions de
partitionnement et on compte les Exchange du plan.

Lancer depuis la racine du dépôt :  python -m pytest tests/test_partitioning.py
"""

import os
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from partitioning import (configure_spark, count_shuffles, cut_lineage,  # noqa: E402
                          partition_links, partition_ranks)

LINKS = [(1, 2), (1, 4), (1, 3), (3, 4), (2, 4), (4, 5), (5, 4), (2, 6)]
P = 4
D = 0.85


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]")
         .appName("test-partitioning").getOrCreate())
    configure_spark(s, P)
    yield s
    s.stop()


def one_iteration(links_deg, ranks):
    """Une itération, comme dans pagerank.py (D omis : c'est un simple nombre)."""
    received = (links_deg.join(ranks, F.col("src") == F.col("id"))
                .withColumn("contrib", F.col("rank") / F.col("count"))
                .groupBy("dst").agg(F.sum("contrib").alias("recu")))
    return (ranks.join(received, F.col("id") == F.col("dst"), "left")
            .withColumn("recu", F.coalesce(F.col("recu"), F.lit(0.0)))
            .withColumn("rank", (1 - D) * F.col("v") + D * F.col("recu"))
            .select("id", "rank", "v"))


def prepare(spark):
    links = spark.createDataFrame(LINKS, "src long, dst long")
    degrees = links.groupBy("src").count()
    links_deg = partition_links(links.join(degrees, "src"), P)
    pages = (links.select(F.col("src").alias("id"))
             .union(links.select(F.col("dst").alias("id"))).distinct())
    n = pages.count()
    ranks = pages.withColumn("v", F.lit(1.0 / n)).withColumn("rank", F.col("v"))
    ranks = cut_lineage(partition_ranks(ranks, P))
    return links_deg, ranks


def test_reglages(spark):
    assert spark.conf.get("spark.sql.adaptive.enabled") == "false"
    assert spark.conf.get("spark.sql.autoBroadcastJoinThreshold") == "-1"
    assert spark.conf.get("spark.sql.shuffle.partitions") == str(P)


def test_un_seul_shuffle_par_iteration(spark):
    links_deg, ranks = prepare(spark)
    for i in range(3):
        new_ranks = one_iteration(links_deg, ranks)
        assert count_shuffles(new_ranks) == 1, f"itération {i + 1}"
        ranks = cut_lineage(new_ranks)


def test_le_shuffle_restant_est_le_groupby(spark):
    links_deg, ranks = prepare(spark)
    plan = one_iteration(links_deg, ranks)._jdf.queryExecution().executedPlan().toString()
    hors_cache = plan.split("InMemoryRelation")[0]
    assert "Exchange hashpartitioning(dst" in hors_cache


def test_la_lignee_ne_grandit_pas(spark):
    # Après la coupure, le plan des rangs n'est plus qu'une seule ligne :
    # la lecture des valeurs gardées (LogicalRDD), quelle que soit l'itération.
    links_deg, ranks = prepare(spark)
    for i in range(3):
        ranks = cut_lineage(one_iteration(links_deg, ranks))
        plan = ranks._jdf.queryExecution().optimizedPlan().toString().strip()
        assert len(plan.split("\n")) == 1, f"itération {i + 1} : {plan}"
        assert plan.startswith("LogicalRDD")
