# Mesure : graphe complet, 6 workers (2026-12-07)

- Cluster `pagerank-6w` : 6 workers + 1 master, `n2-standard-4`, image 2.2 (Spark 3.5), europe-west1.
- Données : `gs://pagerank-wiki-rahaf-2026/data/2018/links.parquet` (163 380 007 liens).
- Code : `main` après la PR n°4 (AQE désactivée, broadcast désactivé, `--partitions 64`).
- Job `f0d02c4a593d43c8b760503f9dd200e3`.
- Résultats : `gs://pagerank-ali-2026/results/full-6w/` (`pr.parquet`, `ppr.parquet`).

## Temps par itération (secondes)

| itération | PR | PPR |
|---|---|---|
| 1 | 82.17 | 61.58 |
| 2 | 29.59 | 24.17 |
| 3 | 27.82 | 23.63 |
| 4 | 29.56 | 24.18 |
| 5 | 28.84 | 25.54 |
| 6 | 29.52 | 27.41 |
| 7 | 29.01 | 26.50 |
| 8 | 30.21 | 26.70 |
| 9 | 29.25 | 28.67 |
| 10 | 31.10 | 26.97 |
| 11 | 31.15 | 26.53 |
| 12 | 30.13 | 27.04 |
| 13 | 31.85 | 27.68 |
| 14 | 28.19 | 29.38 |
| 15 | 28.65 | 29.64 |
| 16 | 27.93 | 30.91 |
| 17 | 28.13 | 29.31 |
| 18 | 22.81 | 29.79 |
| 19 | 23.03 | 29.81 |
| 20 | 21.86 | 30.17 |
| **total 20 itérations** | **620.8** | **585.6** |
| **moyenne des itérations 2 à 20** | **28.3** | **27.6** |

## Top 20

Identiques à ceux des runs 2 et 4 workers (voir run-2w-full.md).
