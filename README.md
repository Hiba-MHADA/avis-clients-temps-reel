# Analyse en direct des avis clients

Projet 9, module Traitement de données en temps réel (Master DSBD, FSBM).

## Équipe
| Membre | Nom | Rôle |
|---|---|---|
| Membre 1 | Yousra Ouatile | Données, ingestion et rejeu dans Kafka |
| Membre 2 | Hiba Mhada | Traitement de flux avec Flink SQL |
| Membre 3 | Aya Moujoud | Analyse du sentiment, anomalies et dashboard |

## Objectif
Rejouer des avis Amazon (Amazon Reviews 2023) comme un flux en direct, calculer
les notes moyennes et les proportions d'avis positifs et négatifs, puis les
afficher sur un dashboard.

## Architecture
Dataset → Kafka (`reviews_raw`) → Flink SQL (`ratings_agg`, `proportions_agg`) → sentiment + dashboard

## Répartition des étapes
| Étape | Contenu | Responsable |
|---|---|---|
| 1 | Chargement et nettoyage du dataset, producteur de rejeu, topic `reviews_raw`, docker-compose (Kafka + Flink) | Yousra Ouatile |
| 2 | Tables Flink SQL (event time, watermark), note moyenne par produit, proportions positif/neutre/négatif, top N, topics `ratings_agg` et `proportions_agg` | Hiba Mhada |
| 3 | Sentiment du texte (VADER), comparaison sentiment/note, détection d'anomalies, dashboard temps réel | Aya Moujoud |

Le travail se fait en relais : une étape démarre quand la précédente a livré.

## Format des messages (topic `reviews_raw`)
{"review_id", "parent_asin", "user_id", "rating", "title", "text", "timestamp", "verified_purchase"}

## Règles de travail
- Chaque membre travaille dans son propre dossier et sur sa propre branche.
- Quand une étape est terminée : Pull Request vers `main`, puis prévenir le groupe.
- Chaque dossier contient un README avec les commandes exactes de lancement.

## Lancement
À compléter à la fin du projet.
