# wikistream-lakehouse

Pipeline **streaming** sur des données réelles : chaque modification de Wikipédia (et des autres wikis Wikimedia) dans le monde, en direct, de l'API publique jusqu'à un **lakehouse Apache Iceberg** interrogeable en SQL.

**Wikimedia EventStreams → Kafka → Spark Structured Streaming → Iceberg (bronze / silver / gold) → Trino**

| | |
|---|---|
| Débit réel mesuré | ~35 événements/s, 1 500 à 3 300 modifications par minute |
| Latence modification → Kafka | p50 **0,5 s**, p95 **1 s** (régime normal) |
| Fraîcheur du silver dans Iceberg | **10 à 15 s** (micro-batch de 30 s) |
| Contrôles qualité | 7 contrôles automatiques, dont *exactly-once* et réconciliation gold ↔ silver |
| Pannes testées | Spark tué en pleine écriture, producteur coupé 2 min : **0 perte, 0 doublon** |

## Architecture

```mermaid
flowchart LR
    W([Wikimedia<br/>EventStreams SSE]) --> P[producer<br/>Python]
    P -- "wiki.recentchange.raw<br/>3 partitions, clé = wiki" --> K[(Kafka 4.4<br/>KRaft)]
    K --> S[Spark 4.1<br/>Structured Streaming]
    S --> B[bronze_events<br/>JSON brut + offsets]
    S --> SV[silver_changes<br/>typé, dédupliqué]
    S --> Q[quarantine<br/>rejets + raison]
    S --> G[gold_wiki_activity_1m<br/>par wiki et par minute]
    B & SV & Q & G --- C[(Catalogue REST Iceberg<br/>fichiers sur SeaweedFS S3)]
    C --> T[Trino 484<br/>SQL]
    M[maintenance<br/>compaction, snapshots] -.-> C
    DQ[checks<br/>qualité des données] -.-> T
```

| Couche | Table Iceberg | Contenu |
|---|---|---|
| Bronze | `bronze_events` | Le JSON reçu tel quel, avec partition et offset Kafka. Rien n'est filtré : on peut toujours rejouer le silver depuis le bronze. |
| Silver | `silver_changes` | Événements typés (23 colonnes), validés, **dédupliqués** sur l'id Wikimedia. Partitionné par jour. |
| Quarantaine | `quarantine` | Événements rejetés, avec la règle qui a échoué et le JSON d'origine. |
| Gold | `gold_wiki_activity_1m` | Par wiki et par minute : modifications, nouvelles pages, part des bots, éditeurs distincts, octets ajoutés et retirés. |

## Démarrage

Prérequis : Docker (~7 Go de RAM libres) et [uv](https://docs.astral.sh/uv/).

```bash
docker compose up -d --build        # Kafka, SeaweedFS, catalogue Iceberg, producer, Spark, Trino
uv sync                             # outils locaux : tests, contrôles qualité
```

Au premier lancement, Spark télécharge ses connecteurs Kafka et Iceberg (~1 min). Les données arrivent dans Iceberg environ 1 minute après le démarrage.

```bash
docker exec -it ws-trino trino --catalog iceberg --schema wiki   # SQL interactif
uv run python -m wikistream.checks                                # contrôles qualité
docker compose run --rm --no-deps -e SPARK_DRIVER_MEMORY=1g spark \
    /opt/wikistream/spark/submit.sh spark/maintenance.py         # maintenance Iceberg
```

Interfaces : Spark UI sur http://localhost:4040, Trino sur http://localhost:8080.

## Exemples de requêtes

[sql/analytics.sql](sql/analytics.sql) contient les wikis les plus actifs, la série temporelle par minute, les plus grosses modifications humaines, les rafales de bots et le *time travel* Iceberg. Extrait d'un run réel :

```text
     wiki     | edits | bot_pct | new_pages
--------------+-------+---------+-----------
 commonswiki  |  6602 |    40.0 |       107
 wikidatawiki |  2871 |     1.2 |        41
 enwiki       |  1636 |    21.6 |        42
 euwiki       |   963 |    99.2 |       943   <- un bot crée des pages en masse
```

Les plus grosses modifications humaines font remonter des cas concrets, comme un ajout de 211 555 octets sur un article de Wikipédia en anglais, annulé à l'octet près 2 minutes plus tard (vandalisme annulé).

## Contrôles qualité

`uv run python -m wikistream.checks` lance 7 contrôles via Trino et sort avec le code 1 si l'un d'eux échoue (utilisable par un orchestrateur ou une alerte) :

| Contrôle | Vérifie que… |
|---|---|
| `freshness` | le dernier événement silver a moins de 5 min |
| `no_loss_bronze_to_silver` | bronze = silver + quarantaine + doublons supprimés (écart < 1 %, jamais négatif) |
| `bronze_exactly_once` | aucun offset Kafka n'est écrit deux fois dans bronze, même après un crash |
| `silver_unique_event_id` | aucun doublon dans silver |
| `gold_reconciles_with_silver` | la somme du gold égale le nombre d'événements silver sur les fenêtres fermées |
| `quarantine_rate` | moins de 1 % d'événements invalides |
| `source_latency_p95` | le p95 de la latence modification → Kafka reste sous 60 s (10 dernières minutes) |

Règles de validation, dans [transform.py](src/wikistream/transform.py) : JSON illisible ou sans id, événements de test Wikimedia (*canary*), date ou wiki manquants, type inconnu, modification sans indicateur bot.

## Pannes testées

| Scénario | Ce qui se passe | Résultat mesuré |
|---|---|---|
| **Spark tué** (`docker kill`) en pleine écriture | Au redémarrage, chaque requête reprend depuis son checkpoint (offsets Kafka + id de batch). Le sink Iceberg ignore un batch déjà commité. | 47 155 lignes bronze, 47 155 offsets distincts : **0 doublon** |
| **Producteur coupé 2 min** | Au redémarrage, il lit dans Kafka l'heure du dernier événement écrit et reprend le flux Wikimedia avec `since=`. Les événements rejoués sont dédupliqués dans silver. | Minutes de la coupure complètes (3 246 et 2 628 événements) : **0 perte** |
| **Coupure réseau** | Reconnexion avec `Last-Event-ID` (SSE) et backoff exponentiel. | Non testé en conditions réelles (seul le parsing SSE est testé) |

Pendant la coupure du producteur, `source_latency_p95` est passé au rouge (p95 de 86 s), car les événements rattrapés arrivent en retard dans Kafka. Ce contrôle a donc bien détecté l'incident.

## Choix techniques

- **Spark Structured Streaming plutôt que Flink.** Spark est le moteur le plus répandu en entreprise. Le traitement en micro-batches de 30 s suffit pour une fraîcheur de l'ordre de la minute.
- **Iceberg avec un catalogue REST.** C'est un format ouvert, lisible par Spark et Trino sans conversion. Il apporte les transactions ACID (indispensables pour écrire en streaming et compacter en même temps), le *time travel* et l'évolution de schéma.
- **SeaweedFS comme stockage S3.** MinIO ne publie plus d'images Docker. SeaweedFS est compatible S3 et sous licence Apache 2.0.
- **Un seul watermark de 3 min** pour la déduplication et les fenêtres du gold. C'est un compromis entre la tolérance aux retards et la latence du gold : une minute est écrite environ 4 min après sa fin.
- **Bronze brut et quarantaine.** Rien n'est perdu silencieusement : un événement est soit dans silver, soit en quarantaine avec sa raison, soit supprimé comme doublon. Le contrôle `no_loss_bronze_to_silver` le vérifie.
- **Maintenance.** Un commit toutes les 30 s crée beaucoup de petits fichiers. `rewrite_data_files` les compacte (9 → 1 fichier sur silver lors d'un essai) **pendant que le streaming écrit**. `expire_snapshots` et `remove_orphan_files` limitent la croissance des métadonnées et du stockage.

## Structure

```text
├── src/wikistream/
│   ├── sse.py           # parser Server-Sent Events
│   ├── producer.py      # EventStreams -> Kafka (reprise après coupure, idempotent)
│   ├── transform.py     # transformations Spark : parsing, validation, gold
│   └── checks.py        # contrôles qualité via Trino
├── spark/
│   ├── streaming_job.py # 4 requêtes streaming -> Iceberg
│   ├── maintenance.py   # compaction, expiration des snapshots, fichiers orphelins
│   └── submit.sh        # spark-submit + configuration du catalogue Iceberg
├── sql/analytics.sql    # requêtes d'exemple (Trino)
├── infra/               # configuration Trino et SeaweedFS
├── tests/               # transformations Spark sur de petits DataFrames, parsing SSE
└── docker-compose.yml   # 6 services avec limites mémoire
```

## Tests

```bash
uv run pytest            # nécessite Java 17+ (JAVA_HOME) pour Spark
uv run ruff check src spark tests
```

Les transformations sont des fonctions pures sur des DataFrames : elles sont testées en batch sur de petits jeux de données, avec la même logique que le streaming. La CI GitHub Actions lance le lint, les tests, la validation du `docker-compose.yml` et la construction de l'image du producteur.

## Limites

- **Tout tourne sur une seule machine** : Spark en mode local, Kafka avec un seul broker sans réplication. Le passage à l'échelle se ferait sur un vrai cluster (Kubernetes, ou un service managé).
- **Les événements en retard de plus de 3 min sont écartés** par le watermark. Ce cas est rare sur ce flux (p95 de 1 s), mais ils ne sont pas comptés.
- **Le gold a environ 4 min de retard** (fenêtre d'une minute + watermark). Il est fait pour l'analyse, pas pour une alerte à la seconde.
- **La maintenance est lancée à la main.** En production, elle serait planifiée (Airflow, cron).
- **Les mesures ci-dessus viennent d'un seul run** d'une vingtaine de minutes, le 5 décembre 2026.

## Pistes d'évolution

- Tableau de bord temps réel (Superset ou Grafana branché sur Trino).
- Détection d'anomalies sur le gold (rafales de bots, vandalisme).
- Orchestration de la maintenance et des contrôles qualité avec Airflow.
- Déploiement cloud avec Terraform (S3 + catalogue managé).
