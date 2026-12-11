-- =====================================================
-- 03_sentiment_agg.sql : proportions positif / neutre / négatif
-- Membre 2 (Hiba) : écrit dans le topic sentiment_agg
-- Positif : rating >= 4 | Neutre : rating = 3 | Négatif : rating <= 2
-- À lancer après 01_source.sql (option -i)
-- Remarque : le HOP est appliqué directement sur reviews_source,
-- car un HOP sur une vue intermédiaire fait planter Flink
-- dans un STATEMENT SET.
-- =====================================================

CREATE TABLE sentiment_agg (
    parent_asin    STRING,        -- 'TOUS' = tous les produits de la fenêtre
    window_start   TIMESTAMP(3),
    window_end     TIMESTAMP(3),
    nb_avis        BIGINT,
    nb_positifs    BIGINT,
    nb_neutres     BIGINT,
    nb_negatifs    BIGINT,
    pct_positifs   DOUBLE,
    pct_neutres    DOUBLE,
    pct_negatifs   DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = 'sentiment_agg',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'raw',
    'key.fields' = 'parent_asin',
    'value.format' = 'json',
    'value.fields-include' = 'ALL'
);

-- Remarque : on utilise SUM(CASE ...) et non COUNT(*) FILTER (...),
-- car Flink confondait COUNT(*) et COUNT(*) FILTER (WHERE rating >= 4)
-- (nb_positifs était égal à nb_avis). Erreur détectée par la vérification pandas.
EXECUTE STATEMENT SET
BEGIN

-- (a) Par produit et par fenêtre glissante (1 h / 10 min)
INSERT INTO sentiment_agg
SELECT parent_asin, window_start, window_end,
       COUNT(*),
       CAST(SUM(CASE WHEN rating >= 4 THEN 1 ELSE 0 END) AS BIGINT),
       CAST(SUM(CASE WHEN rating = 3  THEN 1 ELSE 0 END) AS BIGINT),
       CAST(SUM(CASE WHEN rating <= 2 THEN 1 ELSE 0 END) AS BIGINT),
       ROUND(CAST(SUM(CASE WHEN rating >= 4 THEN 1 ELSE 0 END) AS DOUBLE) * 100 / COUNT(*), 2),
       ROUND(CAST(SUM(CASE WHEN rating = 3  THEN 1 ELSE 0 END) AS DOUBLE) * 100 / COUNT(*), 2),
       ROUND(CAST(SUM(CASE WHEN rating <= 2 THEN 1 ELSE 0 END) AS DOUBLE) * 100 / COUNT(*), 2)
FROM TABLE(
    HOP(TABLE reviews_source, DESCRIPTOR(event_time),
        INTERVAL '10' MINUTE, INTERVAL '1' HOUR))
GROUP BY window_start, window_end, parent_asin;

-- (b) Tous produits confondus, par fenêtre
INSERT INTO sentiment_agg
SELECT 'TOUS', window_start, window_end,
       COUNT(*),
       CAST(SUM(CASE WHEN rating >= 4 THEN 1 ELSE 0 END) AS BIGINT),
       CAST(SUM(CASE WHEN rating = 3  THEN 1 ELSE 0 END) AS BIGINT),
       CAST(SUM(CASE WHEN rating <= 2 THEN 1 ELSE 0 END) AS BIGINT),
       ROUND(CAST(SUM(CASE WHEN rating >= 4 THEN 1 ELSE 0 END) AS DOUBLE) * 100 / COUNT(*), 2),
       ROUND(CAST(SUM(CASE WHEN rating = 3  THEN 1 ELSE 0 END) AS DOUBLE) * 100 / COUNT(*), 2),
       ROUND(CAST(SUM(CASE WHEN rating <= 2 THEN 1 ELSE 0 END) AS DOUBLE) * 100 / COUNT(*), 2)
FROM TABLE(
    HOP(TABLE reviews_source, DESCRIPTOR(event_time),
        INTERVAL '10' MINUTE, INTERVAL '1' HOUR))
GROUP BY window_start, window_end;

END;