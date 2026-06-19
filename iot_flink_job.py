import psycopg2
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment, EnvironmentSettings, DataTypes, Schema
from pyflink.common import Row
from pyflink.common.typeinfo import Types
import statistics

env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)
settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
table_env = StreamTableEnvironment.create(env, environment_settings=settings)

#source
table_env.execute_sql("""
    CREATE TABLE iot_events (
        deviceTypeId INT,
        eventTime TIMESTAMP(3),
        temperature DOUBLE,
        humidity DOUBLE,
        WATERMARK FOR eventTime AS eventTime - INTERVAL '5' SECOND
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'iot_events',
        'properties.bootstrap.servers' = 'localhost:9092',
        'properties.group.id' = 'flink_consumer_v4',
        'properties.auto.offset.reset' = 'latest',
        'format' = 'json'
    )
""")

# sink
table_env.execute_sql("""
    CREATE TABLE iot_aggregated (
        event_time STRING,
        device_type STRING,
        avg_temp DOUBLE,
        median_humidity DOUBLE
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'iot_aggregated',
        'properties.bootstrap.servers' = 'localhost:9092',
        'format' = 'json'
    )
""")

# чтение статичного справочника
def fetch_device_types():
    conn = psycopg2.connect(
        dbname="mydb",
        user="myuser",
        password="password",
        host="localhost",
        port="5432"
    )
    cur = conn.cursor()
    cur.execute("SELECT id, type_name FROM device_types")
    rows = cur.fetchall()
    cur.close()
    conn.close()
    for r in rows:
        yield Row(int(r[0]), str(r[1]))

#таблица
ds_device_types = env.from_collection(
    list(fetch_device_types()),
    type_info=Types.ROW_NAMED(["id", "type_name"], [Types.INT(), Types.STRING()])
)

table_env.create_temporary_view("device_types",
    table_env.from_data_stream(ds_device_types,
        Schema.new_builder()
            .column("id", DataTypes.INT())
            .column("type_name", DataTypes.STRING())
            .build())
)

# Join
enriched = table_env.sql_query("""
    SELECT
        e.deviceTypeId,
        e.eventTime,
        e.temperature,
        e.humidity,
        d.type_name
    FROM iot_events AS e
    LEFT JOIN device_types AS d ON e.deviceTypeId = d.id
""")
table_env.create_temporary_view("enriched_view", enriched)

aggregated = table_env.sql_query("""
    SELECT
        type_name,
        TUMBLE_START(eventTime, INTERVAL '1' MINUTE) AS win_start,
        AVG(temperature) AS avg_temp,
        COLLECT(humidity) AS humidity_list
    FROM enriched_view
    GROUP BY type_name, TUMBLE(eventTime, INTERVAL '1' MINUTE)
""")

ds = table_env.to_data_stream(aggregated)

def calc_median(row: Row) -> Row:
    type_name = row["type_name"]
    win_start = row["win_start"]
    avg_temp = row["avg_temp"]
    humidity_list = row["humidity_list"]

    if humidity_list and len(humidity_list) > 0:
        median_humidity = statistics.median(humidity_list)
    else:
        median_humidity = 0.0

    event_time = win_start.strftime("%H:%M")
    return Row(event_time, type_name, avg_temp, median_humidity)

result_ds = ds.map(
    calc_median,
    output_type=Types.ROW_NAMED(
        ["event_time", "device_type", "avg_temp", "median_humidity"],
        [Types.STRING(), Types.STRING(), Types.DOUBLE(), Types.DOUBLE()]
    )
)

#в Table API, пишем в Kafka
result_table = table_env.from_data_stream(result_ds)
result_table.execute_insert("iot_aggregated").wait()

env.execute("IoT Aggregation Job")