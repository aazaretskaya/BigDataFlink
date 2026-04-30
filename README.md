# Лабораторная работа №3 – Потоковая обработка с Apache Flink

В этой работе реализована потоковая обработка данных с помощью Apache Flink: данные читаются из CSV-файлов, отправляются в Apache Kafka в формате JSON, затем Flink преобразует их в модель «снежинка» и сохраняет в PostgreSQL.

## 1. Структура проекта

- source_data/ – исходные CSV-файлы (10 штук по 1000 строк, всего 10 000 записей)
- generator/ – Python-скрипт, который построчно отправляет CSV-строки в Kafka (в формате JSON)
- flink-job/ – Maven-проект с Flink-джобой, читающей из Kafka и пишущей в PostgreSQL
- docker-compose.yml – конфигурация всех сервисов

## 2. Необходимые инструменты

- Docker Desktop
- Java 11 (через Homebrew: `brew install openjdk@11`)
- Apache Maven (через Homebrew: `brew install maven`)
- DBeaver для проверки данных в PostgreSQL

## 3. Как запустить

### 3.1. Сборка Flink-джобы

cd flink-job
mvn clean package

Если Maven использует не 11-ю Java, временно переключить:

export JAVA_HOME="/opt/homebrew/opt/openjdk@11/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
mvn clean package

### 3.2. Запуск инфраструктуры

Из корня проекта запустить все контейнеры:

cd ..
docker compose up -d

Подождать около минуты, пока Kafka полностью стартует.

### 3.3. Проверить, что топик создался

docker exec bigdataflink-kafka-1 kafka-topics --bootstrap-server kafka:9092 --list

Должен появиться топик `sales_data`.

### 3.4. Дождаться отправки данных генератором

Генератор автоматически начинает работу при старте контейнера. Проверить логи:

docker logs bigdataflink-generator-1

Дождаться, пока в логах не появится `All data sent.` или вывод не прекратится (отправлено ровно 10 000 сообщений).

### 3.5. Запустить Flink-джобу

docker cp flink-job/target/flink-streaming-lab3-1.0.jar bigdataflink-jobmanager-1:/opt/flink/
docker exec -it bigdataflink-jobmanager-1 /opt/flink/bin/flink run -c com.lab3.FlinkStreamingJob /opt/flink/flink-streaming-lab3-1.0.jar

После появления в терминале `Job has been submitted with JobID ...` джоба начнёт обработку.

## 4. Как проверить результат

Подключиться к PostgreSQL через DBeaver:
- Хост: `localhost`
- Порт: `5432`
- База данных: `flinkdb`
- Пользователь: `flinkuser`
- Пароль: `flinkpass`

Выполнить запросы:

-- количество фактов
SELECT count(*) FROM sales_fact;   -- ожидаем ровно 10000

-- цены не нулевые
SELECT sale_id, total_price FROM sales_fact LIMIT 5;

-- целостность связей (каждый запрос должен вернуть 0)
SELECT count(*) FROM sales_fact f
LEFT JOIN dim_customer c ON f.customer_id = c.customer_id
WHERE c.customer_id IS NULL;

SELECT count(*) FROM sales_fact f
LEFT JOIN dim_seller s ON f.seller_id = s.seller_id
WHERE s.seller_id IS NULL;

SELECT count(*) FROM sales_fact f
LEFT JOIN dim_product p ON f.product_id = p.product_id
WHERE p.product_id IS NULL;

## 5. Дополнительно

- Все контейнеры можно остановить командой:
docker compose down

- Если нужно полностью очистить данные (удалить тома):
docker compose down -v

- Flink Web UI доступен по адресу [http://localhost:8081](http://localhost:8081)