from pyflink.table import EnvironmentSettings, StreamTableEnvironment
from pyflink.datastream import StreamExecutionEnvironment

env = StreamExecutionEnvironment.get_execution_environment()
settings = EnvironmentSettings.in_streaming_mode()
t_env = StreamTableEnvironment.create(env, environment_settings=settings)

# Kafka Source
t_env.execute_sql("""
CREATE TABLE taxi_data (
    pickup_datetime TIMESTAMP(3),
    pickup_latitude DOUBLE,
    pickup_longitude DOUBLE,
    passenger_count INT,
    WATERMARK FOR pickup_datetime AS pickup_datetime - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'nyc_taxi_data',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format' = 'json'
)
""")

# Kafka Sink
t_env.execute_sql("""
CREATE TABLE demand_kafka_sink (
    area STRING,
    cnt BIGINT,
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'demand_by_area',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format' = 'json'
)
""")

# PostgreSQL Sink
t_env.execute_sql("""
CREATE TABLE demand_output (
    area STRING,
    cnt BIGINT,
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3)
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://db:5432/airflow',
    'table-name' = 'demand_output',
    'username' = 'airflow',
    'password' = 'airflow',

    'driver' = 'org.postgresql.Driver'
)
""")

# Insert into Kafka Sink
t_env.execute_sql("""
INSERT INTO demand_kafka_sink
SELECT
    CONCAT(FLOOR(pickup_latitude, 0.01), '_', FLOOR(pickup_longitude, 0.01)) AS area,
    COUNT(*) AS cnt,
    TUMBLE_START(pickup_datetime, INTERVAL '1' MINUTE),
    TUMBLE_END(pickup_datetime, INTERVAL '1' MINUTE)
FROM taxi_data
GROUP BY
    TUMBLE(pickup_datetime, INTERVAL '1' MINUTE),
    FLOOR(pickup_latitude, 0.01),
    FLOOR(pickup_longitude, 0.01)
""")

# Insert into PostgreSQL Sink
t_env.execute_sql("""
INSERT INTO demand_output
SELECT
    CONCAT(FLOOR(pickup_latitude, 0.01), '_', FLOOR(pickup_longitude, 0.01)) AS area,
    COUNT(*) AS cnt,
    TUMBLE_START(pickup_datetime, INTERVAL '1' MINUTE),
    TUMBLE_END(pickup_datetime, INTERVAL '1' MINUTE)
FROM taxi_data
GROUP BY
    TUMBLE(pickup_datetime, INTERVAL '1' MINUTE),
    FLOOR(pickup_latitude, 0.01),
    FLOOR(pickup_longitude, 0.01)
""")
t_env.execute("insert_to_jdbc")
