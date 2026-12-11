# Partie Hiba : Traitement de flux avec Flink SQL (Ch. 4)

Calcul en temps réel, avec Flink SQL, des notes moyennes et des proportions
d'avis positifs / neutres / négatifs par produit, à partir du topic Kafka `reviews_raw`.

## 1. Contenu du dossier

```text
hiba/
├── sql/
│   ├── 01_source.sql          table source Kafka + event time + watermark (10 min)
│   ├── 02_ratings_agg.sql     notes moyennes, moyenne cumulée, Top N  -> topic ratings_agg
│   └── 03_sentiment_agg.sql   proportions positif / neutre / négatif  -> topic sentiment_agg
├── verification/
│   └── verif_pandas.py        recalcul avec pandas et comparaison avec Flink
├── tests/
│   └── test_vitesse.ps1       test complet à une vitesse de rejeu donnée
└── README.md
```

## 2. Lancer la chaîne (2 commandes)

Prérequis : Docker Desktop démarré, `data.zip` extrait dans `yousra/` (le fichier
`yousra/data/processed/reviews_clean.jsonl` doit exister), `pip install confluent-kafka pandas`.

Depuis le dossier `yousra` :

```powershell
docker compose up -d
powershell -ExecutionPolicy Bypass -File ..\hiba\tests\test_vitesse.ps1 -Rate 300 -Limit 20000
```

Attendre une quinzaine de secondes entre les deux commandes (démarrage de Kafka).

Le script `test_vitesse.ps1` fait tout : il remet les topics à zéro, lance les deux jobs
Flink, rejoue 20 000 avis en mode simulé (un avis toutes les 5 secondes d'event time),
attend la fin des calculs puis lance la vérification pandas (`VERIFICATION REUSSIE`).
Durée : environ 5 minutes. À la fin, les jobs Flink restent actifs et les topics
`reviews_raw`, `ratings_agg` et `sentiment_agg` restent remplis.
Interface Flink : http://localhost:8081 (2 jobs en `RUNNING`).

Paramètres : `-Rate` (messages/s) et `-Limit` (nombre d'avis rejoués).

## 3. Topics produits

Tous les topics ont 3 partitions. La clé Kafka est `parent_asin` (texte brut).
Les messages sont en JSON. Les dates sont en **UTC**, au format `AAAA-MM-JJ HH:MM:SS`.

### 3.1 `reviews_raw` (entrée, fournie par Yousra)

| Colonne | Type | Description |
|---|---|---|
| `parent_asin` | texte | identifiant du produit |
| `rating` | entier | note de 1 à 5 |
| `title` | texte | titre de l'avis |
| `text` | texte | commentaire |
| `timestamp` | entier | date de l'avis en ms (event time utilisé par Flink) |
| `verified_purchase` | booléen | achat vérifié |
| `original_timestamp` | entier | date réelle d'origine, en ms (mode simulé) |

### 3.2 `ratings_agg` (sortie)

Un seul topic, trois sortes de lignes distinguées par `type_agg`.

| Colonne | Type | Description |
|---|---|---|
| `type_agg` | texte | `fenetre_1h`, `cumulee`, `top_meilleurs` ou `top_pires` |
| `parent_asin` | texte | produit |
| `window_start` | date | début de la fenêtre (vide pour `cumulee`) |
| `window_end` | date | fin de la fenêtre (vide pour `cumulee`) |
| `nb_avis` | entier | nombre d'avis (dans la fenêtre, ou cumulé depuis le début) |
| `note_moyenne` | décimal | note moyenne arrondie à 2 décimales |
| `rang` | entier | 1 à 5 pour le Top N, vide sinon |
| `event_time` | date | date de l'avis qui a déclenché la ligne (seulement `cumulee`) |

- `fenetre_1h` : une ligne par produit et par fenêtre glissante (1 h toutes les 10 min).
- `cumulee` : note moyenne cumulée du produit, mise à jour à chaque nouvel avis.
- `top_meilleurs` / `top_pires` : les 5 meilleurs / moins bons produits de chaque
  fenêtre, **parmi ceux qui ont au moins 3 avis dans la fenêtre**. `rang` = position.

### 3.3 `sentiment_agg` (sortie)

Une ligne par produit et par fenêtre glissante (1 h toutes les 10 min).
Positif : note >= 4. Neutre : note = 3. Négatif : note <= 2.

| Colonne | Type | Description |
|---|---|---|
| `parent_asin` | texte | produit, ou `TOUS` = tous les produits de la fenêtre |
| `window_start` | date | début de la fenêtre |
| `window_end` | date | fin de la fenêtre |
| `nb_avis` | entier | nombre d'avis dans la fenêtre |
| `nb_positifs` | entier | nombre d'avis positifs |
| `nb_neutres` | entier | nombre d'avis neutres |
| `nb_negatifs` | entier | nombre d'avis négatifs |
| `pct_positifs` | décimal | pourcentage de positifs (2 décimales) |
| `pct_neutres` | décimal | pourcentage de neutres |
| `pct_negatifs` | décimal | pourcentage de négatifs |

## 4. Points d'attention

- **Une fenêtre n'est émise qu'après la fermeture par le watermark** : il faut que
  des avis de 10 minutes (d'event time) plus récents que la fin de la fenêtre soient
  arrivés. Les dernières fenêtres d'un rejeu ne sont donc jamais émises.
- Les fenêtres glissantes **se chevauchent** : deux fenêtres consécutives (10 min
  d'écart) partagent 5/6 de leurs avis. Pour détecter une chute brutale de la note,
  comparer plutôt une fenêtre avec celle d'il y a 1 h (6 fenêtres plus tôt), ou
  utiliser les lignes `cumulee`.
- Le topic contient des **mises à jour successives** pour `cumulee` : garder la dernière
  ligne reçue par produit pour obtenir la note cumulée actuelle.
- Relancer `test_vitesse.ps1` efface et recrée les topics. Ne pas le relancer pendant
  qu'un autre programme lit les topics.

## 5. Vérification et résultats des tests

`verification/verif_pandas.py` relit le topic source, recalcule tout avec pandas
(fenêtres, moyenne cumulée, Top N, proportions) et compare avec `ratings_agg` et
`sentiment_agg`, dans les deux sens (lignes manquantes et lignes en trop).
Le watermark est recalculé comme Flink le fait (plus petit des watermarks par partition).

| Avis rejoués | Vitesse demandée | Débit réel | Durée | Résultat |
|---:|---:|---:|---:|---|
| 1 000 | 10 msg/s | 9,88 msg/s | 101,2 s | réussi |
| 1 000 | 200 msg/s | 111,4 msg/s | 9,0 s | réussi |
| 1 000 | 1000 msg/s | 320,9 msg/s | 3,1 s | réussi |
| 20 000 | 300 msg/s | 197,8 msg/s | 101,1 s | réussi |

Rejeu de 20 000 avis : 60 950 lignes `fenetre_1h`, 19 878 `cumulee`, 1 650 Top N et
61 115 lignes `sentiment_agg`, identiques côté Flink et côté pandas.
Les résultats sont les mêmes quelle que soit la vitesse : le calcul dépend de la date
des avis (event time), pas de leur vitesse d'arrivée.

## 6. Problèmes rencontrés et corrigés

1. **`COUNT(*) FILTER (WHERE ...)`** : Flink réutilisait `COUNT(*)` pour la colonne des
   positifs (`nb_positifs` = `nb_avis`). Remplacé par `SUM(CASE WHEN ... THEN 1 ELSE 0 END)`.
   Détecté par la vérification pandas.
2. **`HOP` sur une vue** dans un `STATEMENT SET` : plantage du planificateur Flink.
   Le `HOP` est appliqué directement sur la table source.
3. **Avis perdus lors des rejeux rapides** : avec `table.exec.source.idle-timeout = 30 s`,
   les partitions étaient déclarées inactives avant l'arrivée des avis, et les premiers
   avis des autres partitions étaient écartés comme « en retard ». Corrigé avec 10 min.
   Détecté par les tests à 200 et 1000 msg/s.
4. **Arrondi** : 3,985 donne 3,99 dans Flink et 3,98 en Python. Écart toléré (0,006).