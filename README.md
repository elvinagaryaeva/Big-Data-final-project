### PostgreSQL
sudo service postgresql start

sudo -u postgres createuser myuser --pwprompt #password

sudo -u postgres psql -c 'CREATE DATABASE mydb OWNER myuser;'

psql -h localhost -U myuser -d mydb

\i ddl.sql

\i dml.sql


### Запуск
/opt/kafka/bin/zookeeper-server-start.sh /opt/kafka/config/zookeeper.properties #zookeeper

/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/server.properties #kafka

/opt/kafka/bin/kafka-topics.sh --create --topic iot_events --bootstrap-server localhost:9092

/opt/kafka/bin/kafka-topics.sh --create --topic iot_aggregated --bootstrap-server localhost:9092

/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092 # проверить

\# source ~/flink_env/bin/activate

\# pip install -r requirements.txt

\# sudo ln -sf /usr/bin/python3.10 /usr/local/bin/python

/opt/flink/bin/start-cluster.sh

python iot_generator.py # генератор

/opt/flink/bin/flink run -py iot_flink_job.py # в другом терминале

/opt/kafka/bin/kafka-console-consumer.sh --topic iot_aggregated --bootstrap-server localhost:9092 # результаты

Пример результата:

{"event_time":"17:05","device_type":"Type2","avg_temp":23.006666666666664,"median_humidity":56.269999999999996}

{"event_time":"17:05","device_type":"Type3","avg_temp":24.945384615384608,"median_humidity":59.92}

{"event_time":"17:05","device_type":"Type1","avg_temp":23.094,"median_humidity":42.82}







