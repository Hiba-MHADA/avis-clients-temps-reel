-- =====================================================
-- 02_ratings_agg.sql : notes moyennes par produit
-- Membre 2 (Hiba) : écrit dans le topic ratings_agg
-- À lancer après 01_source.sql (option -i)
-- =====================================================

-- Table de sortie (sink) vers Kafka
CREATE TABLE ratings_agg (
    type_agg      STRING,        -- fenetre_1h | cumulee | top_meilleurs | top_pires
    parent_asin   STRING,
    window_start  TIMESTAMP(3),  -- NULL pour cumulee
    window_end    TIMESTAMP(3),  -- NULL pour cumulee
    nb_avis       BIGINT,
    note_moyenne  DOUBLE,
    rang          BIGINT,        -- 1 à 5 pour le Top N, NULL sinon
    event_time    TIMESTAMP(3)   -- heure de l'avis, seulement pour cumulee
) WITH (
    'connector' = 'kafka',
    'topic' = 'ratings_agg',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'raw',
    'key.fields' = 'parent_asin',
    'value.format' = 'json',
    'value.fields-include' = 'ALL'
);

-- Vue intermédiaire : note par produit et par fenêtre glissante (1 h / 10 min)
CREATE TEMPORARY VIEW notes_fenetre AS
SELECT window_start, window_end, parent_asin,
       COUNT(*) AS nb_avis,
       AVG(CAST(rating AS DOUBLE)) AS note_moyenne
FROM TABLE(
    HOP(TABLE reviews_source, DESCRIPTOR(event_time),
        INTERVAL '10' MINUTE, INTERVAL '1' HOUR))
GROUP BY window_start, window_end, parent_asin;

EXECUTE STATEMENT SET
BEGIN

-- (a) Note moyenne par produit et par fenêtre glissante
INSERT INTO ratings_agg
SELECT 'fenetre_1h', parent_asin, window_start, window_end,
       nb_avis, ROUND(note_moyenne, 2),
       CAST(NULL AS BIGINT), CAST(NULL AS TIMESTAMP(3))
FROM notes_fenetre;

-- (b) Note moyenne cumulée par produit (depuis le début du flux)
INSERT INTO ratings_agg
SELECT 'cumulee', parent_asin,
       CAST(NULL AS TIMESTAMP(3)), CAST(NULL AS TIMESTAMP(3)),
       COUNT(*) OVER w,
       ROUND(AVG(CAST(rating AS DOUBLE)) OVER w, 2),
       CAST(NULL AS BIGINT),
       CAST(event_time AS TIMESTAMP(3))
FROM reviews_source
WINDOW w AS (
    PARTITION BY parent_asin
    ORDER BY event_time
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW);

-- (c) Top 5 des produits les mieux notés par fenêtre (min. 3 avis)
INSERT INTO ratings_agg
SELECT 'top_meilleurs', parent_asin, window_start, window_end,
       nb_avis, ROUND(note_moyenne, 2), rang, CAST(NULL AS TIMESTAMP(3))
FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY window_start, window_end
        ORDER BY note_moyenne DESC, nb_avis DESC) AS rang
    FROM notes_fenetre
    WHERE nb_avis >= 3
)
WHERE rang <= 5;

-- (d) Top 5 des produits les moins bien notés par fenêtre (min. 3 avis)
INSERT INTO ratings_agg
SELECT 'top_pires', parent_asin, window_start, window_end,
       nb_avis, ROUND(note_moyenne, 2), rang, CAST(NULL AS TIMESTAMP(3))
FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY window_start, window_end
        ORDER BY note_moyenne ASC, nb_avis DESC) AS rang
    FROM notes_fenetre
    WHERE nb_avis >= 3
)
WHERE rang <= 5;

END;