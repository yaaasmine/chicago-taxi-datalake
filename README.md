# Chicago Taxi Trips : lakehouse local (Dagster, PySpark, Delta Lake, MinIO)

Pipeline de données de bout en bout qui **ingère** les trajets de taxi de Chicago depuis l'API SODA,
les **nettoie** et les **agrège** avec Spark selon une architecture **médaillon** (bronze → silver → gold)
stockée en **Delta Lake** sur un stockage objet S3 (MinIO), **orchestré par Dagster** (partitions
mensuelles, 18 contrôles qualité) et **exposé** via une **API REST** et un **dashboard**.

> Le sujet du test est conservé dans [`docs/SUJET.md`](docs/SUJET.md).

**L'idée directrice** : chaque ligne téléchargée est comptée contre l'API, puis chaque couche est
réconciliée avec la précédente (`API = bronze = silver + quarantaine`, `silver = totaux gold`). Une ligne
perdue ou comptée deux fois fait échouer un check Dagster, et les checks bloquants arrêtent le run
avant que gold ne soit reconstruit.

![Dashboard](docs/img/dashboard.png)

---

## 1. Démarrage rapide

### Prérequis
- **Docker Desktop** (ou Docker Engine + Compose v2), avec **≥ 6 Go de RAM** alloués à Docker.
- Une connexion Internet (téléchargement depuis `data.cityofchicago.org`).
- Ports libres : `3000` (Dagster), `8501` (dashboard), `8000` (API), `9000/9001` (MinIO), `4040` (Spark UI).

### Lancement pas à pas

```bash
# 1. (optionnel) personnaliser la période / les ressources
cp .env.example .env

# 2. construire et démarrer la plateforme
docker compose up -d --build            # ou : make up

# 3. déclencher le pipeline sur tout le trimestre (UN run : bronze -> silver -> gold + checks)
docker compose exec dagster-daemon python -m taxi_pipeline.launch      # ou : make run
```

Le premier run prend **~9 min 40 s** : ~7 min 20 s de téléchargement (3 mois en parallèle ; l'API
Socrata est lente, ~30 s par page de 50 000 lignes) puis ~2 min 15 s de traitement Spark et de checks.
Les runs suivants sautent le téléchargement des mois déjà complets et prennent ~2 min 15 s.

Depuis l'UI Dagster, c'est équivalent : *Assets → Materialize all → backfill de toutes les partitions*
(la politique `single_run` regroupe les 3 mois dans un seul run).

| Service | URL | Usage |
|---|---|---|
| **Dashboard** | http://localhost:8501 | KPIs, demande, zones, compagnies, qualité des données |
| **Dagster** | http://localhost:3000 | lignage, partitions, runs, logs, résultats des checks |
| **API Gold** | http://localhost:8000/docs | KPIs prêts pour la BI (Swagger) |
| **MinIO console** | http://localhost:9001 (`minioadmin` / `minioadmin`) | buckets `bronze`, `silver`, `gold` |
| **Spark UI** | http://localhost:4040 | uniquement pendant un run |

### Autres commandes

```bash
make run-demo                  # run rapide : 100 000 lignes / mois (~3 min)
make run-month MONTH=2023-02   # retraiter UN mois (idempotent, les autres mois ne bougent pas)
make test                      # 82 tests (pipeline + API), dans les images Docker
make lint                      # ruff (lint + format)
make down / make clean         # arrêt / arrêt + suppression des données
```

Sans `make` (Windows) : chaque cible est une simple commande `docker compose` (voir le [`Makefile`](Makefile)).

```bash
curl http://localhost:8000/kpis/summary
curl "http://localhost:8000/kpis/daily?start=2023-01-01&end=2023-01-07"
curl "http://localhost:8000/zones/top?limit=5"
curl "http://localhost:8000/quality?month=2023-02"
```

---

## 2. Données source & reproductibilité

- **Dataset** : [Taxi Trips (2013-2023)](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew), identifiant Socrata `wrvz-psew`.
- **Période choisie** : **T1 2023**, `[2023-01-01, 2023-04-01)`, soit **1 446 439 trajets bruts**
  (≈ 630 Mo de CSV). Dernière année complète du dataset, volume réaliste mais traitable sur un laptop.
  Paramétrable via `INGEST_START_DATE` / `INGEST_END_DATE` (premiers jours de mois) : ce sont eux qui
  définissent les partitions Dagster.

  | Mois | Lignes API (`count(*)`) | Lignes bronze |
  |---|---|---|
  | 2023-01 | 414 478 | 414 478 |
  | 2023-02 | 446 745 | 446 745 |
  | 2023-03 | 585 216 | 585 216 |

- **Extraction** : un mois = une partition, **paginée** par pages de 50 000 lignes, précédée d'un comptage :

  ```
  GET .../resource/wrvz-psew.json?$select=count(*) AS n&$where=<fenêtre du mois>     # attendu
  GET .../resource/wrvz-psew.csv
      ?$where=trip_start_timestamp >= '2023-01-01T00:00:00' AND trip_start_timestamp < '2023-02-01T00:00:00'
      &$order=trip_start_timestamp, trip_id      # tri déterministe => pagination stable
      &$limit=50000&$offset=0                    # puis 50000, 100000, ... jusqu'à une page incomplète
  ```

  Le mois n'est validé (manifeste `_SUCCESS` écrit) que si le nombre de lignes téléchargées est
  **exactement** celui annoncé par l'API ; sinon le run échoue et silver refuse de lire ce mois.

- Le même client est utilisable **hors Dagster** pour télécharger en local :

  ```bash
  docker compose run --rm --no-deps -v "$PWD/data:/opt/dagster/app/data" dagster-webserver \
      python -m taxi_pipeline.ingestion.soda --start 2023-01-01 --end 2023-04-01 --out data/bronze
  ```

- Un *app token* Socrata (`SODA_APP_TOKEN`) est optionnel ; il relève les quotas de l'API.

---

## 3. Architecture

```mermaid
flowchart LR
    API["API SODA<br/>data.cityofchicago.org"] -->|"count(*) + pages CSV<br/>3 mois en parallèle"| B

    subgraph MinIO["MinIO (S3)"]
        B["<b>bronze</b><br/>CSV brut par mois<br/>+ manifeste SHA-256"]
        S["<b>silver</b> (Delta)<br/>taxi_trips<br/>partitionné par trip_date"]
        Q["<b>silver</b> (Delta)<br/>taxi_trips_rejected<br/>quarantaine + motifs"]
        G["<b>gold</b> (Delta)<br/>6 tables de KPIs"]
    end

    B -->|"Spark : typage, dédup,<br/>règles REJECT / FLAG"| S
    B --> Q
    S -->|"Spark : agrégations,<br/>jointure référentiel"| G
    Q --> G
    G -->|"DuckDB delta_scan"| FA["API FastAPI :8000"]
    FA --> D["Dashboard Streamlit :8501"]

    DG["Dagster :3000<br/>webserver + daemon + Postgres"] -.->|"orchestre, partitions,<br/>18 checks"| B & S & G
```

```
                 ┌──────────────────────────── docker compose ──────────────────────────────┐
 SODA API  ──────┼──►  Dagster (webserver :3000 + daemon)            Postgres (métadonnées)  │
                 │       │  job "taxi_trips_pipeline" (partitions mensuelles)               │
                 │       │  Spark local + Delta Lake dans le conteneur du daemon            │
                 │       ▼                                                                  │
                 │   ┌─────────────────────────── MinIO (S3) :9000 ───────────────────────┐ │
                 │   │ bronze/taxi_trips/month=YYYY-MM/page-NNNNN.csv + _SUCCESS   brut   │ │
                 │   │ silver/taxi_trips/            (Delta, trip_date=...)       nettoyé │ │
                 │   │ silver/taxi_trips_rejected/   (Delta, source_month=...)  quarant.  │ │
                 │   │ gold/{daily_kpis, pickup_zones, hourly_demand, payment_types,      │ │
                 │   │       companies, data_quality}/   (Delta)                          │ │
                 │   └─────────────────────────────────┬──────────────────────────────────┘ │
                 │                                     │ DuckDB (delta_scan sur S3)         │
                 │                                     ▼                                    │
                 │                     API FastAPI :8000 ──► Dashboard Streamlit :8501       │
                 └──────────────────────────────────────────────────────────────────────────┘
```

### Lignage Dagster

```
bronze_taxi_trips ──► silver_taxi_trips ──┬──► gold_daily_kpis
 (partitions mois)     (partitions mois)  ├──► gold_pickup_zones   (jointure 77 community areas)
                                          ├──► gold_hourly_demand
                                          ├──► gold_payment_types
                                          ├──► gold_companies
                                          └──► gold_data_quality
```

![Lignage des assets dans Dagster, tous les checks au vert](docs/img/dagster-lineage.png)

Bronze et silver sont **partitionnés par mois** (`MonthlyPartitionsDefinition`) avec une
`BackfillPolicy.single_run()` : un backfill de N mois s'exécute en **un seul run** (une seule JVM, et les
téléchargements des mois en parallèle). Gold n'est pas partitionné : il est recalculé sur l'ensemble de
silver, donc toujours cohérent, quel que soit le mois retraité.

### Les couches

| Couche | Contenu | Format / partitionnement | Écriture |
|---|---|---|---|
| **Bronze** | pages CSV de l'API, **non modifiées** + manifeste `_SUCCESS` (lignes API, lignes reçues, SHA-256 de chaque page) | CSV, `month=YYYY-MM` | Python (`requests`, `boto3`) |
| **Silver** | trajets typés, dédupliqués, validés, enrichis (`trip_date`, `trip_hour`, `day_of_week`, `trip_duration_min`, `speed_mph`, `quality_flags`, lignage `source_month` / `_source_file`) | **Delta**, `trip_date=` | Spark, `replaceWhere` sur les mois du run |
| **Silver (quarantaine)** | lignes rejetées avec **tous** les motifs (`rejection_reasons`) et le principal (`rejection_reason`) | **Delta**, `source_month=` | Spark, `replaceWhere` |
| **Gold** | 6 tables d'agrégats métier | **Delta** (1 fichier / table) | Spark, overwrite atomique |
| **Exposition** | API REST en lecture seule + dashboard | JSON / web | DuckDB + FastAPI, Streamlit |

### Tables gold

| Table | Grain | Indicateurs |
|---|---|---|
| `daily_kpis` | jour | trajets, taxis actifs, **revenu**, fare, pourboires, panier moyen, **durée moyenne**, distance et vitesse moyennes (trajets fiables), taux de pourboire, trajets signalés |
| `pickup_zones` | community area de prise en charge | **classement**, nom de la zone, trajets, part du total, revenu, panier, durée, distance |
| `hourly_demand` | jour de semaine × heure | trajets, panier moyen, durée moyenne (heatmap) |
| `payment_types` | moyen de paiement | trajets, revenu, panier, pourboire moyen, taux de pourboire, part des trajets avec pourboire |
| `companies` | compagnie | classement, trajets, taxis, trajets / taxi, revenu, taux de pourboire |
| `data_quality` | mois × catégorie × règle | lignes gardées / rejetées par motif / signalées par flag, part du mois |

### Règles qualité (bronze → silver)

Les règles sont **déclaratives** (`transformations/cleaning.py`, une liste de `Rule(nom, condition,
description)`), publiées en métadonnée de l'asset silver. Deux types :

- **REJECT** : la ligne est inutilisable → quarantaine, avec **tous** les motifs qu'elle viole.
- **FLAG** : la ligne est un vrai trajet mais un champ est suspect → gardée, le flag est stocké dans
  `quality_flags`, et gold **exclut ce champ des moyennes qu'il fausserait**.

| Règle | Action | Condition | Lignes T1 2023 |
|---|---|---|---|
| `missing_trip_id` | REJECT | `trip_id` absent | 0 |
| `duplicate_trip_id` | REJECT | `trip_id` déjà gardé (choix déterministe) | 0 |
| `missing_start_timestamp` | REJECT | début absent / illisible | 0 |
| `unparseable_value` | REJECT | une valeur numérique ou date non vide que le cast transformerait en `NULL` | 0 |
| `end_before_start` | REJECT | fin avant le début | 9 |
| `invalid_duration` | REJECT | durée absente, ≤ 0 s ou > 6 h | 29 912 |
| `invalid_distance` | REJECT | distance absente, < 0 ou > 200 miles | 33 |
| `invalid_amount` | REJECT | montant absent, négatif, ou total > 1 000 $ | 1 262 |
| `zero_distance` | FLAG | 0 mile (compteur ne remontant pas la distance) | 126 594 (8,9 %) |
| `speed_outlier` | FLAG | vitesse moyenne > 80 mph | 1 222 |
| `missing_end_timestamp` | FLAG | fin absente | 0 |
| `missing_pickup_area` | FLAG | prise en charge hors Chicago ou masquée | 84 273 |
| `total_mismatch` | FLAG | fare + tips + tolls + extras ≠ total (± 1 $) | 148 |

Pourquoi garder les trajets à 0 mile au lieu de les rejeter : ce sont des courses réelles et payées
(revenu, durée, demande restent justes) ; seule leur distance est fausse. Elles sont donc comptées
partout **sauf** dans la distance et la vitesse moyennes (`is_distance_reliable`).

Avant même silver, l'ingestion vérifie l'**en-tête CSV** de chaque page : si l'API ajoute, supprime ou
renomme une colonne, le mois échoue avant d'écrire quoi que ce soit, au lieu de décaler les valeurs.

### Contrôles qualité (18 asset checks Dagster)

| Check | Ce qu'il vérifie | Cible | Bloquant |
|---|---|---|---|
| `bronze_manifest_integrity` | chaque mois = `count(*)` de l'API ; chaque page = SHA-256 et nb de lignes du manifeste ; aucun fichier manquant ou en trop | bronze | oui |
| `silver_reconciles_with_bronze` | pour chaque mois, **bronze = silver + quarantaine** | silver | oui |
| `silver_trip_id_unique` | `trip_id` unique et non nul | silver | oui |
| `silver_business_rules` | aucune ligne silver ne viole une règle REJECT | silver | oui |
| `silver_rejection_rate` | moins de 5 % de rejets (un pic = changement de format source) | silver | WARN |
| `gold_<table>_reconciles_with_silver` ×5 | `SUM(trips)` = lignes silver, `SUM(revenue)` = revenu silver (aux arrondis près) | gold | non |
| `gold_<table>_unique_grain` ×6 | une seule ligne par clé de grain (sinon toute somme BI compte double) | gold | non |
| `gold_daily_kpis_no_gaps` | aucun jour manquant | gold | WARN |
| `gold_data_quality_reconciles_with_bronze` | gardées + rejetées = bronze, par mois | gold | non |

Un check **bloquant** qui échoue arrête les assets en aval du run : gold n'est jamais reconstruit sur un
silver qui a perdu des lignes, et la BI garde la version précédente. Les résultats et leurs métadonnées
(détail par mois) sont dans l'UI Dagster. Les checks gold n'ont rien en aval à protéger : s'ils
échouent, le check apparaît en rouge sur la table dans l'UI.

**Démonstration d'un check bloquant.** J'ai modifié **un seul caractère** d'une ligne d'une page bronze de
février (même nombre de lignes, contenu différent : le genre de corruption qu'un simple comptage ne
voit pas), puis relancé février :

```
run fb1724ee  FAILURE en 11 s
  bronze_taxi_trips                    succès (mois déjà complet, pas de téléchargement)
  bronze_manifest_integrity            ÉCHEC   {'2023-02': ['checksum mismatch: taxi_trips/month=2023-02/page-00003.csv']}
  silver_taxi_trips, gold_*            jamais lancés : silver et gold gardent leur dernière version valide
```

Après restauration du fichier, le même run repasse au vert (18 / 18 checks, 92 s).

### Résultats du run complet (T1 2023)

Mesuré sur ce poste (Docker Desktop, Windows 11), run unique sur les 3 partitions :

| Étape | Durée | Résultat |
|---|---|---|
| `bronze_taxi_trips` (3 mois en parallèle) | 7 min 21 s | 1 446 439 lignes = `count(*)` de l'API pour chaque mois |
| `silver_taxi_trips` | 1 min 7 s | **1 415 223 valides**, 31 216 rejetées (**2,16 %**), 212 237 flags |
| 6 tables gold | ~34 s | toutes réconciliées avec silver |
| 18 checks | ~30 s | **18 / 18 passés** |
| **Total** | **~9 min 40 s** | ~2 min 15 s quand bronze est déjà complet (contre ~17 min avant le téléchargement parallèle) |

**Retraitement d'un mois** (`make run-month MONTH=2023-02`) : bronze saute le mois (manifeste complet),
silver réécrit **uniquement** février. L'historique Delta le montre : la version 1 est un
`WRITE replaceWhere trip_date >= '2023-02-01' AND trip_date < '2023-03-01'` qui remplace 28 fichiers
(un par jour). Janvier et mars ne sont pas touchés, gold est recalculé et tous les checks repassent.

Quelques résultats métier (T1 2023) :

| Indicateur | Valeur |
|---|---|
| Trajets valides | 1 415 223 |
| Revenu total | 36,4 M$ |
| Panier moyen | 25,72 $ |
| Durée moyenne | 18,7 min |
| Taxis actifs par jour (moyenne) | 1 866 |
| Top zones de prise en charge | Near North Side (21,1 %), O'Hare (16,9 %), Loop (15,9 %) |
| Trajet moyen depuis O'Hare | 52,46 $, 30 min, 14,1 miles |
| Taux de pourboire carte / mobile / espèces | 22,5 % / 20,2 % / ~0 % (non enregistré) |

### Organisation du code

```
.
├── docker-compose.yml            # toute la plateforme (healthchecks, dépendances)
├── Makefile                      # raccourcis (up, run, run-month, test, lint…)
├── .github/workflows/ci.yml      # lint + tests + build des images
├── docker/dagster/               # image Dagster + Spark (Java 17, jars S3A + Delta), utilisateur non-root
├── pipeline/
│   ├── taxi_pipeline/
│   │   ├── definitions.py        # point d'entrée Dagster (assets, checks, job, schedule, resources)
│   │   ├── partitions.py         # partitions mensuelles
│   │   ├── launch.py             # lancement d'un run pour un mois / une plage
│   │   ├── settings.py           # configuration (variables d'environnement)
│   │   ├── resources.py          # SparkResource (S3A + Delta) & S3Resource (boto3)
│   │   ├── lake.py               # écritures Delta (replaceWhere, overwrite, version)
│   │   ├── ingestion/soda.py     # client SODA : comptage, pagination, manifeste (+ CLI)
│   │   ├── transformations/      # logique Spark PURE, testable sans infra
│   │   │   ├── cleaning.py       #   règles REJECT / FLAG déclaratives
│   │   │   ├── aggregations.py   #   tables gold
│   │   │   ├── reconcile.py      #   comparaison de comptages entre couches
│   │   │   └── schema.py  reference.py
│   │   └── assets/               # orchestration : bronze.py silver.py gold.py checks.py
│   └── tests/                    # 74 tests (pytest + Spark/Delta local, faux S3 / fausse API)
├── api/                          # FastAPI + DuckDB (delta_scan) + 8 tests sur de vraies tables Delta
└── dashboard/                    # Streamlit, client de l'API
```

---

## 4. Choix techniques & arbitrages

- **Dagster plutôt qu'Airflow** : les *software-defined assets* correspondent exactement aux couches
  médaillon (lignage natif), les partitions et backfills sont intégrés, et les checks qualité sont des
  objets de première classe (bloquants ou non). Airflow aurait été plus répandu, mais aurait demandé de
  reconstruire à la main lignage, partitions par asset et contrôles.
- **Delta Lake plutôt que Parquet seul** : chaque écriture est une transaction. Concrètement :
  (1) retraiter un mois remplace **ce mois uniquement**, atomiquement (`replaceWhere`) : un lecteur ne voit
  jamais un mois à moitié écrit ; (2) Delta **refuse** une écriture contenant une ligne hors du mois visé,
  ce qui protège d'un bug de partitionnement ; (3) l'historique permet le *time travel* (`versionAsOf`) et
  l'audit. Delta 3.3 est la version construite pour Spark 3.5 ; DuckDB le lit nativement (`delta_scan`).
  Iceberg aurait été un choix équivalent ; Delta s'intègre plus simplement à Spark sans catalogue.
- **Bronze strictement brut** : les pages CSV sont stockées telles quelles (pas de recompression ni de
  conversion), ce qui permet de rejouer silver/gold sans re-télécharger et de prouver l'origine de chaque
  ligne (`_source_file`). Le manifeste SHA-256 rend toute altération détectable.
- **Comptage contre l'API** : la pagination par `$offset` peut silencieusement renvoyer moins de lignes
  (timeouts, page tronquée) ; comparer au `count(*)` de la même requête transforme ce risque en échec
  explicite.
- **Typage explicite côté silver** : tout est lu en `string` puis casté. Spark transforme une valeur
  illisible en `NULL` sans rien dire ; on compare donc la valeur brute et la valeur castée, et la ligne
  part en quarantaine (`unparseable_value`) au lieu de perdre l'information en silence.
- **Spark en mode local** plutôt qu'un cluster : 1,5 M de lignes tiennent sur une machine ; un cluster
  aurait ajouté RAM, services et réseau sans bénéfice. La `SparkResource` isole la configuration : pointer
  vers un cluster (`SPARK_MASTER`) ou un service managé ne change pas les assets.
- **Une JVM par run** (`in_process_executor`) : toutes les étapes partagent la même `SparkSession` (pas de
  redémarrage de Spark par asset). Contrepartie : les assets gold s'exécutent séquentiellement (≈ secondes).
- **Téléchargement parallèle par mois** (threads) : l'API est le goulot (~30 s/page) ; 3 mois en
  parallèle divisent la durée d'ingestion par ~3 sans surcharger l'API.
- **MinIO** : code identique à un vrai S3 (S3A, boto3, httpfs). Un bucket par couche facilite les droits.
- **Exposition** : DuckDB lit les tables Delta directement sur MinIO (pas de base à synchroniser) ;
  FastAPI documente l'API (Swagger) ; le dashboard Streamlit consomme l'API comme le ferait un outil BI.
- **Séparation orchestration / logique** : `transformations/` = fonctions `DataFrame → DataFrame` sans
  I/O, testées unitairement ; `assets/` lit, appelle et écrit. L'ingestion est testée avec un faux S3 et une
  fausse API (mois tronqué, reprise, `force`).

### Limites connues

- Les timestamps du dataset sont en **heure locale de Chicago sans fuseau** : ils sont conservés tels
  quels (session Spark en UTC, aucune conversion), ce qui est correct pour des agrégats par jour / heure.
- La ville **arrondit les timestamps au quart d'heure** et masque certaines zones pour l'anonymat : la
  demande horaire est donc approximative à ± 15 min, et une partie des trajets est en zone « Unknown ».
- Les **pourboires en espèces ne sont pas enregistrés** : le taux de pourboire n'a de sens que par moyen
  de paiement (c'est pourquoi il est dans `payment_types` et pas dans un KPI global).
- La déduplication ne se fait qu'à l'intérieur des mois traités ensemble ; c'est suffisant ici car un
  `trip_id` a un seul timestamp de début, donc un seul mois.
- Gold est recalculé intégralement à chaque run (quelques secondes ici) ; à plus grande échelle il
  faudrait des agrégats incrémentaux.
- L'API n'a pas d'authentification et MinIO utilise les identifiants par défaut : c'est un environnement
  local de démonstration.

### Difficultés rencontrées

Quelques problèmes concrets rencontrés en route, et ce qu'ils ont changé dans le code :

| Problème | Solution |
|---|---|
| L'image officielle `minio/minio` n'est plus publiée sur Docker Hub | build communautaire `pgsty/minio`, version épinglée ; le code ne parle que l'API S3 |
| L'API SODA est lente et instable : jusqu'à 85 s pour une requête, des timeouts sur certaines pages | timeouts longs, 6 réessais avec backoff, mois reprenables (manifeste), puis 3 mois en parallèle (17 min → 9 min 40 s) |
| Un mois téléchargé en mode démo (100 000 lignes) aurait été considéré comme complet ensuite | le manifeste enregistre le plafond utilisé ; un mois n'est sauté que s'il correspond exactement à la demande |
| Une page tronquée par l'API passerait inaperçue avec une pagination `$offset` | comptage `count(*)` avant téléchargement, mois en échec si l'écart n'est pas nul |
| Après le passage des conteneurs en utilisateur non-root, l'ancien volume Dagster (créé en root) n'était plus inscriptible | volume recréé ; tous les dossiers de travail sont `chown` dans les images |
| La première version du check `unparseable_value` re-parsait chaque colonne : le plan Spark devenait énorme et sa compilation coûtait ~75 s de plus à chaque écriture (mesuré sur février) | on compare la valeur brute à la colonne déjà castée au lieu de parser deux fois (première exécution : 80 s → 5 s) |
| Après plusieurs runs, le conteneur du daemon accumulait des JVM Spark zombies et silver ralentissait (3 min 25 s au lieu de ~1 min) ; un redémarrage rétablissait les temps | `init: true` dans Compose (tini en PID 1 récupère les processus orphelins) |

---

## 5. Avec plus de temps

- **Incrémental en gold** : `MERGE` Delta des seuls jours impactés, et `OPTIMIZE` / `VACUUM` planifiés.
- **Évolution de schéma** : aujourd'hui un changement de colonnes côté API fait échouer l'ingestion
  (volontairement) ; il faudrait un contrat versionné et une migration. Et de l'alerting (Slack) sur
  échec de run ou de check.
- **Sensor de fraîcheur** sur la source (le dataset 2013-2023 est figé ; la ville publie les années
  suivantes dans un nouveau dataset) et intégration de ce dataset 2024+.
- **Enrichissements** : météo, géométries des community areas (GeoParquet) pour des cartes.
- **Industrialisation** : code location Dagster séparée (gRPC), secrets hors `.env`, cluster Spark ou
  service managé, observabilité (durées, coûts), images plus légères (multi-stage).
- **Sécurité** : utilisateurs MinIO par couche (lecture seule pour l'API), TLS, authentification de l'API.
