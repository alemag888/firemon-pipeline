CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS mart;

-- Сырая таблица под формат kanari.io (кластеры пожаров)
CREATE TABLE IF NOT EXISTS raw.fire_events
(
    id              String,
    centroid_lon    Float64,
    centroid_lat    Float64,
    bbox_min_lon    Float64,
    bbox_min_lat    Float64,
    bbox_max_lon    Float64,
    bbox_max_lat    Float64,
    count           UInt32,
    viirs_count     UInt32,
    goes_count      UInt32,
    mtg_count       UInt32,
    first_seen      DateTime,
    last_seen       DateTime,
    max_frp         Float32,
    max_conf        String,
    confidence      String,
    ingested_at     DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(first_seen)
ORDER BY (first_seen, id)
TTL first_seen + INTERVAL 90 DAY;

-- Витрина для карты
CREATE TABLE IF NOT EXISTS mart.fire_map_points
(
    event_date      Date,
    centroid_lon    Float64,
    centroid_lat    Float64,
    count           UInt32,
    max_frp         Float32,
    max_conf        String,
    confidence      String,
    satellites      UInt8
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, centroid_lon, centroid_lat);

-- Витрина для панели
CREATE TABLE IF NOT EXISTS mart.fire_stats_daily
(
    stat_date           Date,
    total_events        UInt32,
    total_detections    UInt32,
    avg_frp             Float32,
    max_frp             Float32,
    high_confidence     UInt32,
    active_satellites   UInt8,
    updated_at          DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY stat_date;
