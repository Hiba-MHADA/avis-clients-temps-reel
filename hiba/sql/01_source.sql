-- =====================================================
-- 01_source.sql : table source Flink SQL sur Kafka
-- Membre 2 (Hiba) : traitement de flux
-- =====================================================

SET 'execution.runtime-mode' = 'streaming';
SET 'table.local-time-zone' = 'UTC';
-- Une partition Kafka silencieuse pendant plus de 10 minutes n'est plus attendue
-- pour faire avancer le watermark. Valeur volontairement grande : avec 30 s,
-- les partitions étaient déclarées inactives au démarrage et des avis étaient
-- perdus (écartés comme "en retard") lors des rejeux rapides.
SET 'table.exec.source.idle-timeout' = '10 min';

CREATE TABLE reviews_source (
    parent_asin        STRING,
    rating             INT,
    title              STRING,
    `text`             STRING,
    `timestamp`        BIGINT,
    verified_purchase  BOOLEAN,
    original_timestamp BIGINT,
    -- Event time : conversion du timestamp (ms) en TIMESTAMP_LTZ
    event_time AS TO_TIMESTAMP_LTZ(`timestamp`, 3),
    -- Watermark : on tolère 10 minutes de retard
    WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'reviews_raw',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-hiba',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);