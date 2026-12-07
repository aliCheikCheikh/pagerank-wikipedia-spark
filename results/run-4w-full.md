# Mesure : graphe complet, 4 workers (2026-12-03)

- Cluster `pagerank-4w` : 4 workers + 1 master, `n2-standard-4`, image 2.2 (Spark 3.5), europe-west1.
- Données : `gs://pagerank-wiki-rahaf-2026/data/2018/links.parquet` (163 380 007 liens).
- Code : `main` après la PR n°4 (AQE désactivée, broadcast désactivé, `--partitions 64`).
- Job `d13a61e4031a4f0cba76ae377fe5ab79`.
- Résultats : `gs://pagerank-ali-2026/results/full-4w/` (`pr.parquet`, `ppr.parquet`).

## Temps par itération (secondes)

| itération | PR | PPR |
|---|---|---|
| 1 | 102.66 | 74.11 |
| 2 | 36.96 | 34.33 |
| 3 | 36.81 | 31.26 |
| 4 | 36.52 | 30.17 |
| 5 | 36.86 | 31.15 |
| 6 | 36.66 | 31.15 |
| 7 | 37.37 | 31.78 |
| 8 | 38.69 | 32.78 |
| 9 | 37.64 | 33.45 |
| 10 | 35.96 | 36.43 |
| 11 | 35.31 | 35.41 |
| 12 | 35.47 | 34.77 |
| 13 | 36.19 | 35.34 |
| 14 | 35.82 | 36.34 |
| 15 | 35.60 | 36.29 |
| 16 | 37.51 | 37.08 |
| 17 | 37.74 | 40.12 |
| 18 | 30.84 | 37.39 |
| 19 | 27.16 | 39.90 |
| 20 | 28.79 | 37.53 |
| **total 20 itérations** | **776.6** | **736.8** |
| **moyenne des itérations 2 à 20** | **35.5** | **34.9** |

Accélération par rapport à 2 workers (moyenne it. 2 à 20) : PR 70,3 / 35.5 = 1.98x ; PPR 66,8 / 34.9 = 1.92x.

## Top 20

Identiques à ceux du run 2 workers (voir run-2w-full.md).
