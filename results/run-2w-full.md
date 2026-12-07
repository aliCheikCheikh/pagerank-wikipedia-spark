# Mesure : graphe complet, 2 workers (2026-12-03)

- Cluster `pagerank-2w` : 2 workers + 1 master, `n2-standard-4`, image 2.2 (Spark 3.5), europe-west1.
- Données : `gs://pagerank-wiki-rahaf-2026/data/2018/links.parquet` (163 380 007 liens).
- Code : `main` après la PR n°4 d'Alexis (AQE désactivée, broadcast désactivé, `--partitions 64`).
- Job `ca55aa6521b34aceaa0b02eee5a522fa` : de 10:07 à 11:01 UTC, soit 54 min au total.
- Résultats : `gs://pagerank-ali-2026/results/full-2w/` (`pr.parquet`, `ppr.parquet`).

## Temps par itération (secondes)

| itération | PR | PPR |
|---|---|---|
| 1 | 186.38 | 129.03 |
| 2 | 73.78 | 49.94 |
| 3 | 76.40 | 51.76 |
| 4 | 73.18 | 58.92 |
| 5 | 73.59 | 60.91 |
| 6 | 75.17 | 60.39 |
| 7 | 74.07 | 68.92 |
| 8 | 77.83 | 70.65 |
| 9 | 72.17 | 72.54 |
| 10 | 73.62 | 73.14 |
| 11 | 72.76 | 71.84 |
| 12 | 72.07 | 67.13 |
| 13 | 75.83 | 69.60 |
| 14 | 75.13 | 70.26 |
| 15 | 71.57 | 70.87 |
| 16 | 68.36 | 70.57 |
| 17 | 65.52 | 69.62 |
| 18 | 58.61 | 72.67 |
| 19 | 56.46 | 70.27 |
| 20 | 49.98 | 69.73 |
| **total 20 itérations** | **1522.5** | **1398.8** |
| **moyenne des itérations 2 à 20** | **70.3** | **66.8** |

L'itération 1 est plus longue : elle lit le Parquet et construit la table en cache (liens + degrés).

## Preuve : un seul Exchange par itération

Plan affiché par `explain()` à la 1re itération du PR (abrégé). Le seul `Exchange` hors de
`InMemoryRelation` est celui du `groupBy("dst")`. Les deux `Exchange (src, 64)` sous
`InMemoryRelation` ont servi une seule fois, avant la boucle, à construire `links_deg` (cache).

```
*(6) Project [id, ((v * 0.15) + ((coalesce(recu, 0.0) + (v * D)) * 0.85)) AS rank, v]
+- *(6) SortMergeJoin [id], [dst], LeftOuter
   :- *(1) Sort [id ASC NULLS FIRST]
   :  +- *(1) Project [id, v]
   :     +- *(1) Scan ExistingRDD[id, v, rank]
   +- *(5) Sort [dst ASC NULLS FIRST]
      +- *(5) HashAggregate(keys=[dst], functions=[sum(contrib)])
         +- Exchange hashpartitioning(dst, 64)                  <- le seul shuffle de l'itération
            +- *(4) HashAggregate(keys=[dst], functions=[partial_sum(contrib)])
               +- *(4) Project [dst, (rank / count) AS contrib]
                  +- *(4) SortMergeJoin [src], [id], Inner      <- jointure liens ⨝ rangs sans shuffle
                     :- InMemoryTableScan [src, dst, count]
                     :     +- InMemoryRelation [src, dst, count]
                     :           +- SortMergeJoin [src], [src]
                     :              :- Exchange hashpartitioning(src, 64)   (une seule fois)
                     :              :     +- FileScan parquet links.parquet
                     :              +- HashAggregate count(1)
                     :                 +- Exchange hashpartitioning(src, 64) (une seule fois)
                     :                       +- FileScan parquet links.parquet
                     +- *(3) Sort [id ASC NULLS FIRST]
                        +- *(3) Scan ExistingRDD[id, v, rank]   <- rangs après localCheckpoint()
```

## Top 20

**PageRank** : United States, World War II, United Kingdom, Germany, The New York Times,
Association football, List of sovereign states, Race and ethnicity in the United States Census,
India, Canada, New York City, Animal, Catholic Church, China, Australia, Italy, London, Japan,
Russia, England.

**PPR depuis Nantes (67453)** : Nantes (0.152), Departments of France, Communes of France, Paris,
World War II, Loire-Atlantique, Loire, United States, Brittany, Pays de la Loire, Germany,
United Kingdom, Communes of the Loire-Atlantique department, Prefectures in France, Italy,
Marseille, Latin, Nantes Metropolis, French Revolution, Spain.

**PPR / PR (PPR ≥ 1e-6)** : Nantes, Château des Ducs de Bretagne, Ile de Nantes, Brittany (region),
West France, Passage Pommeraye, Coupes de France, Palais de la Bourse (Nantes), Cantons of Nantes,
Paul-Louis Rossi, Fouace, Île de Nantes, Tour Bretagne, Johanna Rolland, Order of the Ladies of
the Cord, Estuaire (biennale), A Little Tour in France, Timeline of Nantes,
École de design Nantes Atlantique, Piriac-sur-Mer.
