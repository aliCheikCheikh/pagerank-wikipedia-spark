"""Tests de src/pagerank.py sur un petit graphe, comparés à networkx.

Pages : 1 Nantes, 2 Loire, 3 FC Nantes, 4 France, 5 États-Unis,
6 une page sans lien sortant (pour tester D).

Lancer depuis la racine du dépôt :  python -m pytest tests/
"""

import os
import sys

import networkx as nx
import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from pagerank import pagerank, ratio  # noqa: E402

LINKS = [(1, 2), (1, 4), (1, 3), (3, 4), (2, 4), (4, 5), (5, 4), (2, 6)]
NANTES = 1


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]")
         .appName("test-pagerank")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
    yield s
    s.stop()


@pytest.fixture(scope="module")
def links(spark):
    return spark.createDataFrame(LINKS, "src long, dst long")


def as_dict(ranks):
    return {row["id"]: row["rank"] for row in ranks.collect()}


def reference(source=None):
    g = nx.DiGraph(LINKS)
    perso = {source: 1} if source is not None else None
    return nx.pagerank(g, alpha=0.85, personalization=perso,
                       tol=1e-12, max_iter=1000)


def test_contrat_colonnes(links):
    ranks = pagerank(links, iterations=2)
    assert ranks.columns == ["id", "rank"]
    assert dict(ranks.dtypes) == {"id": "bigint", "rank": "double"}


@pytest.mark.parametrize("source", [None, NANTES])
def test_somme_egale_1(links, source):
    # check_sum=True vérifie la somme à chaque itération (assert dans la boucle).
    ranks = as_dict(pagerank(links, iterations=20, source=source, check_sum=True))
    assert sum(ranks.values()) == pytest.approx(1.0, abs=1e-9)


@pytest.mark.parametrize("source", [None, NANTES])
def test_comme_networkx(links, source):
    # networkx itère jusqu'à convergence : on fait pareil avec assez d'itérations.
    ours = as_dict(pagerank(links, iterations=100, source=source))
    ref = reference(source)
    assert set(ours) == set(ref)
    for page, value in ref.items():
        assert ours[page] == pytest.approx(value, abs=1e-6), f"page {page}"


def test_source_absente(links):
    with pytest.raises(ValueError):
        pagerank(links, source=999)


def test_ratio_seuil(links):
    pr = pagerank(links, iterations=20)
    ppr = pagerank(links, iterations=20, source=NANTES)
    rows = {r["id"]: r["ratio"] for r in ratio(pr, ppr, min_ppr=0.03).collect()}
    assert 6 not in rows            # PPR de la page 6 ≈ 0,02, sous le seuil
    assert max(rows, key=rows.get) == NANTES
