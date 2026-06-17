kafka_sink=# CREATE EXTENSION IF NOT EXISTS hll;

CREATE TABLE daily_summary_per_station_and_direction (
                                                         station_type VARCHAR(50),
                                                         wind_direction CHAR(1),
                                                         activity_date DATE,
                                                         sum_pm25 DECIMAL,
                                                         sum_edge_layer DECIMAL,
                                                         avg_pm25 DECIMAL,
                                                         avg_edge_layer DECIMAL,
                                                         station_every_dir_hll hll(14, 5),
                                                         measurement_count BIGINT DEFAULT 0,
                                                         PRIMARY KEY (station_type, wind_direction, activity_date)
);

CREATE OR REPLACE FUNCTION varchar_to_hll_cast(varchar)
RETURNS hll AS $$
SELECT decode($1, 'base64')::hll;
$$ LANGUAGE SQL IMMUTABLE STRICT;

CREATE CAST (varchar AS hll)
    WITH FUNCTION varchar_to_hll_cast(varchar)
AS IMPLICIT;