# Analyse en temps réel des avis clients

Projet de fin de module — Traitement des données en temps réel — Master Big Data et Data Science.

## 1. Objectif et périmètre

Cette première partie prépare les avis clients et les rejoue dans Apache Kafka à une vitesse configurable. Apache Flink SQL peut ensuite consommer ces messages pour calculer les agrégations temporelles (Membre 2). L'analyse textuelle et le dashboard relèvent du Membre 3.

**Architecture :** Amazon Reviews 2023 → EDA et preprocessing → JSONL → Producer Python → Kafka → Flink SQL / Consumer Python.

## 2. Dataset et préparation

- Source : [Amazon Reviews 2023 — McAuley Lab](https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023).
- Catégorie : `All_Beauty`.
- Données brutes : `data/raw/All_Beauty.jsonl`.
- Données préparées : `data/processed/reviews_clean.jsonl`.

| Indicateur | Résultat |
|---|---:|
| Avis initiaux | 701 528 |
| Produits uniques (avant nettoyage) | 112 565 |
| Avis sans texte supprimés | 720 |
| Doublons supprimés | 7 261 |
| Avis supprimés au total | 7 981 |
| Avis conservés | 693 547 (98,86 %) |
| Attributs conservés | 6 |
| Taille du fichier nettoyé (affichage du notebook) | 203,32 Mio |

Les doublons sont identifiés à partir de `user_id`, `asin`, `parent_asin`, `timestamp`, `rating` et `text`. Les avis retenus sont triés par timestamp croissant. Les dates originales sont conservées en millisecondes Unix. Le fichier nettoyé ne contient ni valeur manquante, ni texte vide, ni identifiant produit vide, ni note invalide selon les vérifications effectuées.

## 3. Structure du projet

```text
amazon-reviews-realtime/
├── data/
│   ├── raw/
│   │   └── All_Beauty.jsonl
│   └── processed/
│       └── reviews_clean.jsonl
├── notebooks/
│   ├── 01_exploration.ipynb
│   ├── 02_preprocessing.ipynb
│   └── 03_performance_tests.ipynb
├── connectors/
│   └── flink-sql-connector-kafka-3.3.0-1.20.jar
├── src/
│   ├── producer.py
│   └── consumer_test.py
├── docker-compose.yml
├── requirements.txt
└── README.md
```

Le notebook de performance rassemble les résultats expérimentaux ; il ne relance pas automatiquement les tests Kafka.

## 4. Prérequis et installation (première utilisation)

- Python 3, pip, Docker Desktop en cours d'exécution et Docker Compose v2.
- Kafka 3.9.1 en mode KRaft ; Flink 1.20.1 avec Java 17 ; connecteur Kafka SQL 3.3.0-1.20.
- Ports locaux 9092 (Kafka) et 8081 (Flink) libres. Les commandes ci-dessous sont prévues pour PowerShell, depuis la racine du projet.

Installer les dépendances Python :

```powershell
python -m pip install -r requirements.txt
```

Vérifier que `data/processed/reviews_clean.jsonl` est présent. S'il n'est pas fourni, récupérer le fichier brut depuis la [catégorie All_Beauty](https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023/tree/main/raw/review_categories), le placer dans `data/raw/`, puis exécuter les notebooks 01 et 02 dans l'ordre (depuis `notebooks/`).

Si le connecteur JAR n'est pas fourni, le télécharger avant de démarrer Docker :

```powershell
New-Item -ItemType Directory -Force connectors | Out-Null
Invoke-WebRequest -Uri "https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar" -OutFile ".\connectors\flink-sql-connector-kafka-3.3.0-1.20.jar"
```

Démarrer et vérifier les conteneurs :

```powershell
docker compose up -d
docker compose ps
```

Une fois Kafka prêt, créer le topic principal (à faire la première fois, ou après une réinitialisation du stockage) :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic reviews_raw --partitions 3 --replication-factor 1
```

Vérifier les partitions :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic reviews_raw
```

Interface Flink : http://localhost:8081

## 5. Lancement courant en deux commandes

Une fois les dépendances installées, le fichier nettoyé disponible et le topic créé :

```powershell
docker compose up -d
python src/producer.py --rate 50 --limit 1000
```

Exécuter la deuxième commande lorsque Kafka est prêt. Par défaut, le producer utilise `reviews_raw` et les timestamps historiques. Pour observer les messages pendant le rejeu, ouvrir un second terminal :

```powershell
python src/consumer_test.py --limit 1000
```

Le consumer de test utilise un nouveau groupe à chaque exécution et lit depuis le début du topic. Pour valider un rejeu isolé, utiliser un topic neuf et le nombre exact de messages envoyés. Ne pas relancer plusieurs fois le producer sur un même topic en supposant qu'il efface les avis précédents : chaque rejeu ajoute de nouveaux messages.

### Paramètres du producer

| Paramètre | Valeur par défaut | Description |
|---|---|---|
| `--rate` | `10` | Débit cible en messages/seconde |
| `--limit` | `0` | Nombre maximal d'avis ; 0 = fichier complet |
| `--topic` | `reviews_raw` | Topic Kafka de destination |
| `--time-mode` | `historical` | `historical` ou `simulated` |
| `--event-step-ms` | `5000` | Espacement des événements simulés en millisecondes |

## 6. Rejeu simulé pour les agrégations Flink

L'EDA a montré que 98,62 % des groupes produit-heure historiques non vides ne contiennent qu'un seul avis. Le mode simulé rapproche les événements pour faciliter la démonstration des fenêtres temporelles sans modifier les dates originales.

Créer un topic de démonstration neuf, par exemple `reviews_demo_m2` :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic reviews_demo_m2 --partitions 3 --replication-factor 1
```

Lancer le rejeu une seule fois sur ce topic vide :

```powershell
python src/producer.py --rate 50 --limit 1000 --topic reviews_demo_m2 --time-mode simulated --event-step-ms 5000
```

Vérifier la réception :

```powershell
python src/consumer_test.py --limit 1000 --topic reviews_demo_m2
```

Le temps simulé débute le 10 septembre 2023 à 00:00:00 UTC. Pour 1 000 messages espacés de 5 secondes, la durée entre le premier et le dernier événement est de 1 h 23 min 15 s. Cette durée est distincte de la durée réelle d'envoi (20,84 s lors du test).

Le topic `reviews_demo` a déjà été utilisé pour le test sur le PC de développement. Sur un autre PC, les topics et messages existants ne sont pas transférés avec les fichiers du projet.

## 7. Contrat des messages Kafka (pour M2 et M3)

- Broker depuis le PC : `localhost:9092`.
- Broker depuis les services Docker du projet : `kafka:29092`.
- Topic principal : `reviews_raw` ; topic de démonstration : à convenir entre les membres (ex. `reviews_demo_m2`).
- 3 partitions ; facteur de réplication 1 (un broker local).
- Clé Kafka : `parent_asin`, encodée en UTF-8.
- Valeur : objet JSON encodé en UTF-8.

| Champ | Type JSON | Type Flink SQL | Description |
|---|---|---|---|
| `parent_asin` | string | STRING | Identifiant produit parent |
| `rating` | integer | INT | Note entière de 1 à 5 |
| `title` | string | STRING | Titre de l'avis |
| `text` | string | STRING | Texte de l'avis |
| `timestamp` | integer | BIGINT | Temps de l'événement, Unix en ms |
| `verified_purchase` | boolean | BOOLEAN | Achat vérifié |
| `original_timestamp` | integer, facultatif | BIGINT | Date historique, présente uniquement en mode simulé |

Exemple de message simulé (texte abrégé pour illustration) :

```json
{
  "parent_asin": "B000050FDE",
  "rating": 5,
  "title": "The best electric toothbrush ever, REALLY!",
  "text": "We have used Oral-B products for 15 years.",
  "timestamp": 1694304000000,
  "verified_purchase": false,
  "original_timestamp": 973052658000
}
```

Les agrégations par note utiliseront : positif (4–5), neutre (3), négatif (1–2). Cette classification est distincte de l'analyse textuelle avec VADER.

## 8. Vérification de la lecture avec Flink SQL (pour M2)

Ouvrir le client SQL :

```powershell
docker compose exec jobmanager /opt/flink/bin/sql-client.sh
```

Dans Flink SQL, utiliser le topic de démonstration choisi à l'étape 6 (ou remplacer sa valeur par `reviews_raw` pour le mode historique) :

```sql
SET 'execution.runtime-mode' = 'streaming';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'table.local-time-zone' = 'UTC';

CREATE TABLE reviews_source (
    parent_asin STRING,
    rating INT,
    title STRING,
    `text` STRING,
    `timestamp` BIGINT,
    verified_purchase BOOLEAN,
    original_timestamp BIGINT,
    event_time AS TO_TIMESTAMP_LTZ(`timestamp`, 3),
    WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'reviews_demo_m2',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-test',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

SELECT parent_asin, rating, event_time FROM reviews_source;
```

Ce test de lecture a été réussi sur le topic `reviews_demo` lors du développement. Les résultats `+I` représentent des insertions. Arrêter la requête avec `Ctrl+C`, puis quitter avec `QUIT;`.

Pour les fenêtres, le watermark dépend de la progression du temps des événements. Avec un rejeu fini, les dernières fenêtres peuvent rester ouvertes faute de nouveaux événements. M2 devra tenir compte de ce comportement et de l'éventuelle inactivité des partitions. Les agrégations, les topics de sortie et le dashboard ne sont pas encore validés dans cette première partie.

## 9. Résultats expérimentaux

| Messages | Débit cible (msg/s) | Débit réel (msg/s) | Durée (s) | Reçus | Erreurs détectées |
|---:|---:|---:|---:|---:|---:|
| 100 | 10 | 9,93 | 10,07 | 100 | 0 |
| 1 000 | 50 | 48,23 | 20,73 | 1 000 | 0 |
| 5 000 | 100 | 94,89 | 52,69 | 5 000 | 0 |
| 10 000 | 500 | 390,55 | 25,61 | 10 000 | 0 |

Les quatre tests historiques totalisent 16 100 transmissions (échantillons pouvant se recouvrir) et un taux de réception observé de 100 %. Les clés, la structure JSON et l'ordre des timestamps par partition ont été vérifiés. Le mode simulé a également transmis 1 000 messages sans erreur détectée.

Le débit maximal observé est de 390,55 msg/s. L'écart avec la cible de 500 msg/s peut notamment être lié à la temporisation Python et à l'environnement local. Ces mesures ne constituent pas une mesure de la capacité maximale de Kafka ni une garantie exactly-once de bout en bout. L'idempotence du producer concerne les réessais internes, pas les rejeux volontaires du même fichier.

## 10. Arrêt et dépannage

Arrêter les services en conservant les données :

```powershell
docker compose stop
```

Ou supprimer les conteneurs du projet tout en conservant le volume nommé :

```powershell
docker compose down
```

Ne pas utiliser `docker compose down -v` si les messages doivent être conservés.

En cas de problème :

```powershell
docker compose ps -a
docker compose logs kafka --tail 50
```

- `port is already allocated` : identifier le conteneur ou programme qui occupe le port 9092 ; arrêter uniquement le service concurrent si possible.
- `service "kafka" is not running` : vérifier les logs, puis démarrer le service après correction.
- `UnknownHostException` : vérifier la configuration `hostname: kafka` et le listener du contrôleur dans le fichier Compose corrigé. Si nécessaire, recréer seulement Kafka sans effacer le volume : `docker compose up -d --force-recreate --no-deps kafka`.
- `Coordinator load in progress: retrying` : avertissement transitoire observé lors du démarrage ; contrôler le bilan de livraison.

## 11. Livraison et suite du projet

Membre 1 : fournir le Compose corrigé, les deux scripts Python, les notebooks, le fichier nettoyé, le connecteur JAR et les dépendances Python. Communiquer le contrat JSON et convenir du topic de démonstration avec M2 et M3.

Membre 2 : source Flink SQL, fenêtres glissantes, moyenne cumulée, proportions et Top N, topics d'agrégats.

Membre 3 : sentiment textuel, incohérences, anomalies, dashboard et intégration finale.

La lecture Kafka → Flink et les tests de rejeu ont été validés sur le PC de développement. La reproduction sur un second PC et le lancement complet de la chaîne finale restent à vérifier avec le groupe.
