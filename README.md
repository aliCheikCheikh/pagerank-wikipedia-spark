# PageRank et PageRank personnalisé sur Wikipédia avec PySpark (DataFrame)

Projet du cours *Large Scale Data Management* (Pascal Molli, Nantes Université), 2026-2027.

**Membres du groupe :** Ali Cheikh, Abdulla Rahaf, Nteneau Simo Alexis

## Objectif

Calculer, sur le graphe des liens de Wikipédia anglais (WikiLinkGraphs, 1er mars 2018, 163 380 007 liens) :
- le **PageRank** classique : quelle est l'entité au centre de Wikipédia ?
- le **PageRank personnalisé (PPR)** depuis l'article *Nantes* (id 67453) : à quoi ressemble Wikipédia vu depuis Nantes ?

Contraintes : PySpark **DataFrame** uniquement (ni RDD, ni GraphFrames), d = 0,85, 20 itérations, somme des rangs = 1.

## Organisation du dépôt

| Dossier | Contenu |
|---|---|
| `src/prepare_data.py` | Conversion des fichiers WikiLinkGraphs (`.csv.gz`) en Parquet : liens, titres, échantillon 10 % |
| `src/pagerank.py` | PageRank, PPR, top 20 et rapport PPR / PR |
| `src/partitioning.py` | Réglages Spark pour un seul shuffle par itération (co-partitionnement) |
| `tests/` | Tests sur un petit graphe, comparaison avec `networkx.pagerank` (11 tests) |
| `scripts/` | Création et suppression des clusters Dataproc |
| `results/` | Mesures brutes de chaque run (temps par itération, top 20, plan d'exécution) |
| `docs/` | Organisation du groupe et règles de travail |

## Algorithme

À chaque itération, pour chaque page p :

```
r(p) <- (1 - d) * v(p) + d * ( somme sur u -> p de r(u) / deg(u)  +  v(p) * D )
```

- `deg(u)` : nombre de liens sortants de u ;
- `D` : somme des rangs des pages sans lien sortant (leur rang est redistribué selon v, sinon la somme diminuerait) ;
- **PageRank** : v(p) = 1/N pour toutes les pages ;
- **PPR depuis Nantes** : v(Nantes) = 1 et v(p) = 0 ailleurs. Le « saut aléatoire » ramène toujours à Nantes.

On part de r = v. La somme des rangs vaut 1 à chaque itération (vérifié par `test_somme_egale_1`).
Les résultats sur un petit graphe sont identiques à ceux de `networkx.pagerank` à 1e-6 près (`test_comme_networkx`).

Une itération en DataFrame :
1. jointure `liens ⨝ rangs` sur `src = id`, puis `contrib = rank / deg` ;
2. `groupBy("dst").sum("contrib")` : ce que chaque page reçoit (**le seul shuffle**) ;
3. `D` par une jointure `left_anti` avec la table des degrés ;
4. jointure gauche avec les rangs (les pages qui ne reçoivent rien ont 0), puis la formule ;
5. `localCheckpoint()` pour couper la lignée.

## Résultats

### Top 20 du PageRank

| # | Page | PageRank |
|---|---|---|
| 1 | United States | 1,41e-3 |
| 2 | World War II | 6,55e-4 |
| 3 | United Kingdom | 6,19e-4 |
| 4 | Germany | 5,58e-4 |
| 5 | The New York Times | 5,27e-4 |
| 6 | Association football | 5,26e-4 |
| 7 | List of sovereign states | 5,24e-4 |
| 8 | Race and ethnicity in the United States Census | 5,00e-4 |
| 9 | India | 4,92e-4 |
| 10 | Canada | 4,69e-4 |
| 11 | New York City | 4,43e-4 |
| 12 | Animal | 4,12e-4 |
| 13 | Catholic Church | 4,09e-4 |
| 14 | China | 4,06e-4 |
| 15 | Australia | 3,97e-4 |
| 16 | Italy | 3,88e-4 |
| 17 | London | 3,85e-4 |
| 18 | Japan | 3,83e-4 |
| 19 | Russia | 3,80e-4 |
| 20 | England | 3,80e-4 |

**L'entité au centre de Wikipédia anglais est *United States***, avec un rang plus de deux fois supérieur au deuxième.

### Top 20 du PPR depuis Nantes

| # | Page | PPR |
|---|---|---|
| 1 | Nantes | 0,1522 |
| 2 | Departments of France | 1,91e-3 |
| 3 | Communes of France | 1,69e-3 |
| 4 | Paris | 1,22e-3 |
| 5 | World War II | 1,06e-3 |
| 6 | Loire-Atlantique | 1,05e-3 |
| 7 | Loire | 1,04e-3 |
| 8 | United States | 1,04e-3 |
| 9 | Brittany | 8,42e-4 |
| 10 | Pays de la Loire | 8,36e-4 |
| 11 | Germany | 8,25e-4 |
| 12 | United Kingdom | 8,07e-4 |
| 13 | Communes of the Loire-Atlantique department | 7,65e-4 |
| 14 | Prefectures in France | 7,19e-4 |
| 15 | Italy | 6,89e-4 |
| 16 | Marseille | 6,81e-4 |
| 17 | Latin | 6,65e-4 |
| 18 | Nantes Metropolis | 6,44e-4 |
| 19 | French Revolution | 6,38e-4 |
| 20 | Spain | 6,00e-4 |

### Top 20 du rapport PPR / PR (seuil : PPR ≥ 1e-6)

| # | Page | PPR | PR | PPR / PR |
|---|---|---|---|---|
| 1 | Nantes | 0,1522 | 1,08e-5 | 14 066 |
| 2 | Château des Ducs de Bretagne | 2,21e-4 | 2,67e-8 | 8 276 |
| 3 | Ile de Nantes | 2,21e-4 | 2,67e-8 | 8 276 |
| 4 | Brittany (region) | 2,21e-4 | 2,67e-8 | 8 276 |
| 5 | West France | 2,21e-4 | 2,82e-8 | 7 851 |
| 6 | Passage Pommeraye | 2,23e-4 | 2,86e-8 | 7 821 |
| 7 | Coupes de France | 2,21e-4 | 2,85e-8 | 7 751 |
| 8 | Palais de la Bourse (Nantes) | 2,36e-4 | 3,14e-8 | 7 513 |
| 9 | Cantons of Nantes | 2,22e-4 | 2,96e-8 | 7 498 |
| 10 | Paul-Louis Rossi | 2,21e-4 | 3,02e-8 | 7 318 |
| 11 | Fouace | 2,21e-4 | 3,11e-8 | 7 118 |
| 12 | Île de Nantes | 4,11e-4 | 6,12e-8 | 6 711 |
| 13 | Tour Bretagne | 2,28e-4 | 3,57e-8 | 6 385 |
| 14 | Johanna Rolland | 2,40e-4 | 3,86e-8 | 6 230 |
| 15 | Order of the Ladies of the Cord | 2,23e-4 | 3,66e-8 | 6 075 |
| 16 | Estuaire (biennale) | 2,23e-4 | 3,68e-8 | 6 070 |
| 17 | A Little Tour in France | 2,21e-4 | 3,70e-8 | 5 986 |
| 18 | Timeline of Nantes | 2,21e-4 | 3,86e-8 | 5 738 |
| 19 | École de design Nantes Atlantique | 2,32e-4 | 4,42e-8 | 5 251 |
| 20 | Piriac-sur-Mer | 2,27e-4 | 4,32e-8 | 5 242 |

**Choix du seuil.** Sans seuil, une page presque jamais atteinte depuis Nantes peut avoir un rapport énorme par hasard : un tout petit PPR divisé par un PR encore plus petit. Le seuil 1e-6 garde les pages qu'un marcheur aléatoire parti de Nantes visite au moins une fois par million de pas. Il est bien en dessous des valeurs du top 20 (environ 2,2e-4), donc il ne retire aucune page réellement liée à Nantes.

### Commentaire des différences

- **PageRank** : les pages les plus citées de tout Wikipédia. Ce sont des pays, de grands événements (World War II) et des pages citées comme source dans des milliers d'articles (*The New York Times*, les recensements américains). Wikipédia anglais est centré sur les États-Unis et le Royaume-Uni.
- **PPR depuis Nantes** : Nantes garde 15 % du rang, car le saut aléatoire y revient toujours. Viennent ensuite la géographie administrative française (départements, communes, Loire-Atlantique, Pays de la Loire, Bretagne). Mais les grandes pages mondiales restent présentes (United States, World War II, Germany) : elles sont fortes partout, y compris depuis Nantes.
- **Rapport PPR / PR** : diviser par le PR retire ces pages fortes partout. Il reste ce qui est **propre à Nantes** : monuments (Château des Ducs de Bretagne, Passage Pommeraye, Tour Bretagne), quartiers (Île de Nantes), la maire (Johanna Rolland), une spécialité (la fouace), un événement culturel (Estuaire).
- Les pages du top du rapport ont presque toutes un PPR d'environ 2,21e-4. C'est exactement ce qu'elles reçoivent d'un lien direct depuis Nantes : 0,85 × 0,1522 / 585 liens sortants = 2,21e-4. Ce sont des pages citées par l'article Nantes et presque nulle part ailleurs (leur PR est proche du minimum).

## Temps d'exécution

Machines : Dataproc, image 2.2 (Spark 3.5), `n2-standard-4` (4 vCPU, 16 Go) pour le master et tous les workers, europe-west1.
64 partitions (`--partitions 64`). Le temps par itération est la moyenne des itérations 2 à 20 : l'itération 1 est plus longue, car elle lit le Parquet et construit la table des liens en cache.

| Workers | Préparation des données (s) | PR : temps par itération (s) | PPR : temps par itération (s) | PR : 20 itérations (s) | PPR : 20 itérations (s) |
|---|---|---|---|---|---|
| 2 | 982 | 70,3 | 66,8 | 1 523 | 1 399 |
| 4 | | 35,5 | 34,9 | 777 | 737 |
| 6 | | 28,3 | 27,6 | 621 | 586 |

La préparation (conversion `.csv.gz` → Parquet) n'a été faite qu'une fois, sur 2 workers. Elle sert ensuite à tous les runs.

**Analyse.**
- **De 2 à 4 workers**, le temps par itération est divisé par 1,98 (PR) et 1,91 (PPR) : presque parfait.
- **De 4 à 6 workers**, il n'est divisé que par 1,25. Avec 64 partitions, 4 workers ont 16 cœurs et traitent les 64 tâches d'une étape en 4 vagues de 16. 6 workers ont 24 cœurs : 64 / 24 = 2,67, donc 3 vagues, dont la dernière à moitié vide. Le gain attendu est donc 4 / 3 = 1,33, proche du 1,25 mesuré. Le reste vient du shuffle, qui envoie plus de données par le réseau quand il y a plus de machines.
- Avec 6 workers, un nombre de partitions multiple de 24 (par exemple 72 ou 96) utiliserait mieux les cœurs.

Les mesures complètes, itération par itération, sont dans `results/`.

## Plan d'exécution d'une itération

Plan affiché par `explain()` à la 1re itération du PageRank, sur le cluster (abrégé, run 2 workers) :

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

Comment le lire (de bas en haut) :
- **Il y a un seul `Exchange` exécuté à chaque itération** : `hashpartitioning(dst, 64)`, le regroupement des contributions par page de destination (`groupBy("dst")`).
- La jointure `liens ⨝ rangs` (`SortMergeJoin [src], [id]`) n'a **aucun `Exchange`** au-dessus de ses deux entrées : elle se fait sur place.
- Les deux `Exchange (src, 64)` sont sous `InMemoryRelation` : ils ont servi **une seule fois, avant la boucle**, à construire la table en cache des liens avec leur degré. Aux itérations suivantes, Spark relit cette table en mémoire (`InMemoryTableScan`).
- `partial_sum` est une somme locale faite avant le shuffle : chaque machine additionne d'abord ses propres contributions, ce qui réduit les données envoyées.

Le test `tests/test_partitioning.py` vérifie aussi automatiquement, sur le petit graphe, qu'il y a exactement 1 `Exchange` par itération hors cache.

### Co-partitionnement

Les deux tables de la jointure sont rangées avec **la même clé, le même nombre de partitions (64) et la même fonction de hachage** :
- les **liens** sont rangés par `src` en 64 partitions, une seule fois, quand on construit la table en cache `links_deg` ;
- les **rangs** sont rangés par `id` en 64 partitions : ils sortent de la jointure avec `recu`, qui suit le `groupBy("dst")`, et `spark.sql.shuffle.partitions = 64`.

La partition i des liens ne contient donc que des pages sources u avec `hash(u) mod 64 = i`, et le rang de u est dans la partition i des rangs. Spark le sait et joint les partitions deux à deux sans rien envoyer sur le réseau.

Trois réglages (`src/partitioning.py`, `configure_spark`) rendent cela possible :
- `spark.sql.shuffle.partitions = 64` : le shuffle du `groupBy` produit le même nombre de partitions que les liens ;
- `spark.sql.adaptive.enabled = false` : sinon l'AQE fusionne des petites partitions après un shuffle et Spark ne connaît plus le rangement des rangs. Il ajoute alors deux `Exchange` par itération ;
- `spark.sql.autoBroadcastJoinThreshold = -1` : sur le petit graphe des tests, Spark enverrait sinon toute la table des rangs à chaque tâche (broadcast), ce qui masquerait le co-partitionnement.

### Coupure de la lignée

À la fin de chaque itération, `ranks = ranks.localCheckpoint()` garde les valeurs calculées en mémoire des exécuteurs et oublie la « recette ». Sans cela, le plan de l'itération 20 contiendrait les 19 précédentes, et chaque action recalculerait tout depuis le début. Dans le plan, les rangs apparaissent comme `Scan ExistingRDD`.

**Le partitionnement est-il conservé ?** Oui, mais à une condition, que nous avons vérifiée sur Spark 3.5.1 et 4.2.0 : l'AQE doit être désactivée **avant** le `localCheckpoint()`. Si le checkpoint est fait pendant que l'AQE est active, Spark perd l'information de partitionnement, et la jointure suivante refait un shuffle vers 200 partitions, même si l'AQE est désactivée ensuite. C'est pourquoi `configure_spark` est appelée au tout début du programme. Avec ce réglage, le plan ci-dessus montre que la jointure de l'itération suivante ne refait aucun shuffle.

## Reproduire les expériences

```bash
# 1. Tests locaux (petit graphe, comparaison avec networkx)
pip install -r requirements.txt
python -m pytest tests/

# 2. Créer un cluster de N workers (N = 2, 4 ou 6), avec --max-idle=30m
./scripts/create_cluster.sh 2

# 3. Soumettre le job
gcloud dataproc jobs submit pyspark src/pagerank.py \
  --cluster=pagerank-2w --region=europe-west1 \
  --py-files=src/partitioning.py \
  -- --links gs://<bucket-donnees>/data/2018/links.parquet \
     --titles gs://<bucket-donnees>/data/2018/titles.parquet \
     --output gs://<bucket-resultats>/results/full-2w \
     --partitions 64

# 4. Supprimer le cluster dès la fin
./scripts/delete_cluster.sh 2
```

La préparation des données (`src/prepare_data.py`) se lance de la même façon, une seule fois, pour écrire `links.parquet`, `titles.parquet` et `links_10pct.parquet` dans le bucket. Il faut la lancer avant l'étape 3.

## Références

- S. Brin, L. Page. *The Anatomy of a Large-Scale Hypertextual Web Search Engine*, 1998.
- M. Zaharia et al. *Resilient Distributed Datasets*, NSDI 2012.
- M. Armbrust et al. *Spark SQL*, SIGMOD 2015.
- C. Consonni, D. Laniado, A. Montresor. *WikiLinkGraphs*, ICWSM 2019.
