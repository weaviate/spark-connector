import time
import os
from os import path
import json
import re
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
import pytest
import docker
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, DoubleType, BooleanType, IntegerType, \
    DateType
import weaviate
from weaviate.classes.config import DataType, Property
import pandas as pd
from testcontainers.community.kafka import KafkaContainer
from kafka import KafkaProducer

from .movie_schema import movie_collection, movie_description, movie_properties
from .event_schema import event_collection, event_description, event_properties, spark_event_schema
from .byov_schema import byov_collection, byov_description, byov_properties, spark_byov_schema
from .person_schema import person_collection, person_properties, spark_person_schema


def get_connector_version():
    version_file = open("version.sbt", "r")
    version_str = version_file.read()
    version_file.close()
    return re.search(r"version :=\ \"(.*)\"", version_str).group(1)


def wait_until_ready(max_attempts: int = 10) -> bool:
    import requests, time
    for i in range(max_attempts):
        try:
            if requests.get("http://localhost:8080/v1/.well-known/ready", timeout=5).status_code == 200:
                return True
        except requests.RequestException:
            pass
        if i < max_attempts - 1:
            time.sleep(1)
    return False


connector_version = os.environ.get("CONNECTOR_VERSION", get_connector_version())
scala_version = os.environ.get("SCALA_VERSION", "2.13")
weaviate_version = os.environ.get("WEAVIATE_VERSION", "1.32.17")
spark_connector_jar_path = os.environ.get(
    "CONNECTOR_JAR_PATH", f"target/scala-{scala_version}/spark-connector-assembly-{connector_version}.jar"
)


@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder
        .appName("Weaviate Pyspark Tests")
        .master('local')
        .config("spark.jars", spark_connector_jar_path)
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    # spark.sparkContext.setLogLevel("INFO")
    return spark


@pytest.fixture
def weaviate_client():
    container_name = "weaviate-python-integration-tests"
    client = docker.from_env()
    client.containers.run(
        f"semitechnologies/weaviate:{weaviate_version}",
        detach=True,
        name=container_name,
        ports={"8080/tcp": "8080", "50051/tcp": "50051"},
        environment={"QUERY_DEFAULTS_LIMIT": 25,
                     "AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED": "true",
                     "DEFAULT_VECTORIZER_MODULE": "none",
                     "CLUSTER_HOSTNAME": "node1",
                     "PERSISTENCE_DATA_PATH": "./data"},
    )
    time.sleep(3)
    if not wait_until_ready():
        raise RuntimeError("Weaviate is not ready, stopping tests")
    wclient = weaviate.connect_to_local(host="localhost", port=8080, grpc_port=50051)
    try:
        yield wclient
    finally:
        wclient.close()
        client.containers.get(container_name).remove(force=True)
    time.sleep(2)


def test_string_arrays(spark: SparkSession, weaviate_client: weaviate.WeaviateClient):
    weaviate_client.collections.create("Article", properties=[
        Property(name="title", data_type=DataType.TEXT),
        Property(name="keywords", data_type=DataType.TEXT_ARRAY),
        Property(name="keywords2", data_type=DataType.TEXT_ARRAY),
        Property(name="keywords3", data_type=DataType.TEXT_ARRAY),
        Property(name="title2", data_type=DataType.TEXT),
        Property(name="title3", data_type=DataType.TEXT),
        Property(name="title4", data_type=DataType.TEXT),
        Property(name="title5", data_type=DataType.TEXT),
        Property(name="title6", data_type=DataType.TEXT),
    ])

    spark_schema = StructType([
        StructField('title', StringType(), True),
        StructField('keywords', ArrayType(StringType()), True),
        StructField('keywords2', ArrayType(StringType()), True),
        StructField('keywords3', ArrayType(StringType()), True),
        StructField('title2', StringType(), True),
        StructField('title3', StringType(), True),
        StructField('title4', StringType(), True),
        StructField('title5', StringType(), True),
        StructField('title6', StringType(), True),
    ])
    articles = [
        ("Sam and Sam", ["keyword1", "keyword2"], [""], [""], "", "", "", "", ""),
        ("", [], [""], [""], "", "", "", "", ""),
    ]
    df = spark.createDataFrame(data=articles, schema=spark_schema)
    df.write.format("io.weaviate.spark.Weaviate") \
        .option("scheme", "http") \
        .option("host", "localhost") \
        .option("port", "8080") \
        .option("grpc:host", "localhost") \
        .option("grpc:port", "50051") \
        .option("className", "Article") \
        .mode("append").save()

    weaviate_articles = weaviate_client.collections.use("Article").query.fetch_objects().objects
    weaviate_articles.sort(key=lambda o: o.properties["title"], reverse=True)
    assert len(weaviate_articles) == 2
    assert weaviate_articles[0].properties["title"] == "Sam and Sam"
    assert weaviate_articles[0].properties["keywords"] == articles[0][1]
    assert weaviate_articles[1].properties["title"] == ""
    assert weaviate_articles[1].properties["keywords"] == articles[1][1]


def test_null_values(spark: SparkSession, weaviate_client: weaviate.WeaviateClient):
    weaviate_client.collections.create("Article", properties=[
        Property(name="title", data_type=DataType.TEXT),
        Property(name="keywords", data_type=DataType.TEXT_ARRAY),
        Property(name="keywords2", data_type=DataType.TEXT_ARRAY),
        Property(name="double", data_type=DataType.NUMBER),
        Property(name="doubleArray", data_type=DataType.NUMBER_ARRAY),
        Property(name="integer", data_type=DataType.INT),
        Property(name="integerArray", data_type=DataType.INT_ARRAY),
        Property(name="bool", data_type=DataType.BOOL),
        Property(name="date", data_type=DataType.DATE),
    ])

    spark_schema = StructType([
        StructField('title', StringType(), True),
        StructField('keywords', ArrayType(StringType()), True),
        StructField('double', DoubleType(), True),
        StructField('doubleArray', ArrayType(DoubleType()), True),
        StructField('integer', IntegerType(), True),
        StructField('integerArray', ArrayType(IntegerType()), True),
        StructField('bool', BooleanType(), True),
        StructField('date', DateType(), True),
        StructField('keywords2', ArrayType(StringType()), True),
    ])
    articles = [
        (None, [None], None, None, None, None, None, None, []),
        (None, [None], None, None, None, None, None, None, []),
    ]
    df = spark.createDataFrame(data=articles, schema=spark_schema)
    df.write.format("io.weaviate.spark.Weaviate") \
        .option("scheme", "http") \
        .option("host", "localhost") \
        .option("port", "8080") \
        .option("grpc:host", "localhost") \
        .option("grpc:port", "50051") \
        .option("className", "Article") \
        .mode("append").save()

    weaviate_articles = weaviate_client.collections.use("Article").query.fetch_objects().objects
    assert len(weaviate_articles) == 2
    article = weaviate_articles[1].properties
    assert article["title"] == ""
    assert article["keywords"] == [""]
    assert article["keywords2"] == []
    assert article["double"] == 0.0
    assert article["doubleArray"] == []
    assert article["integer"] == 0
    assert article["integerArray"] == []
    assert article["bool"] == False
    assert article["date"] == datetime(1970, 1, 1, tzinfo=timezone.utc)


def test_id_column(spark: SparkSession, weaviate_client: weaviate.WeaviateClient):
    weaviate_client.collections.create("Article", properties=[
        Property(name="title", data_type=DataType.TEXT),
    ])

    spark_schema = StructType([
        StructField('id', StringType(), True),
        StructField('title', StringType(), True),
    ])
    article1_id = str(uuid.UUID(int=1))
    articles = [(article1_id, "Sam and Sam")]
    df = spark.createDataFrame(data=articles, schema=spark_schema)
    df.write.format("io.weaviate.spark.Weaviate") \
        .option("scheme", "http") \
        .option("host", "localhost") \
        .option("port", "8080") \
        .option("grpc:host", "localhost") \
        .option("grpc:port", "50051") \
        .option("className", "Article") \
        .option("id", "id") \
        .mode("append").save()

    weaviate_articles = weaviate_client.collections.use("Article").query.fetch_objects().objects
    assert len(weaviate_articles) == 1
    assert str(weaviate_articles[0].uuid) == article1_id

    # PySpark converts a uuid.UUID in a StringType column to its string form.
    article2_id = uuid.UUID(int=2)
    articles = [(article2_id, "Sam and Sam")]
    df = spark.createDataFrame(data=articles, schema=spark_schema)
    df.write.format("io.weaviate.spark.Weaviate") \
        .option("scheme", "http") \
        .option("host", "localhost") \
        .option("port", "8080") \
        .option("grpc:host", "localhost") \
        .option("grpc:port", "50051") \
        .option("className", "Article") \
        .option("id", "id") \
        .mode("append").save()

    weaviate_ids = {str(o.uuid) for o in weaviate_client.collections.use("Article").query.fetch_objects().objects}
    assert weaviate_ids == {article1_id, str(article2_id)}


movie_spark_schema = StructType([
    StructField('movie_id', DoubleType(), True),
    StructField('best_rating', DoubleType(), True),
    StructField('worst_rating', DoubleType(), True),
    StructField('url', StringType(), True),
    StructField('title', StringType(), True),
    StructField('poster_link', StringType(), True),
    StructField('genres', StringType(), True),
    StructField('actors', StringType(), True),
    StructField('director', StringType(), True),
    StructField('description', StringType(), True),
    StructField('date_published', StringType(), True),
    StructField('keywords', StringType(), True),
    StructField('rating_value', DoubleType(), True),
    StructField('review_aurthor', StringType(), True),
    StructField('review_date', StringType(), True),
    StructField('review_body', StringType(), True),
    StructField('duration', StringType(), True),
])


def test_large_movie_dataset(spark: SparkSession, weaviate_client: weaviate.WeaviateClient):
    weaviate_client.collections.create(movie_collection, description=movie_description, properties=movie_properties)
    basepath = path.dirname(__file__)
    movies_csv_path = path.abspath(path.join(basepath, "movies.csv"))
    data = pd.read_csv(movies_csv_path, engine="python", on_bad_lines='skip')
    movies = []
    for i in range(0, len(data)):
        item = data.iloc[i]
        movies.append({
            'movie_id': float(item['id']),
            'url': str(item['url']),
            'title': str(item['Name']).lower(),
            'poster_link': str(item['PosterLink']),
            'genres': str(item['Genres']),
            'actors': str(item['Actors']).lower(),
            'director': str(item['Director']).lower(),
            'description': str(item['Description']),
            'date_published': str(item['DatePublished']),
            'keywords': str(item['Keywords']),
            'worst_rating': float(item['WorstRating']),
            'best_rating': float(item['BestRating']),
            'rating_value': float(item['RatingValue']),
            'review_aurthor': str(item['ReviewAurthor']),
            'review_body': str(item['ReviewBody']),
            'review_date': str(item['ReviewDate']),
            'duration': str(item['duration'])
        })

    df = spark.createDataFrame(data=movies, schema=movie_spark_schema)
    df.write.format("io.weaviate.spark.Weaviate") \
        .option("scheme", "http") \
        .option("host", "localhost") \
        .option("port", "8080") \
        .option("grpc:host", "localhost") \
        .option("grpc:port", "50051") \
        .option("className", "Movies") \
        .mode("append").save()

    result = weaviate_client.collections.use(movie_collection).aggregate.over_all(total_count=True)
    assert result.total_count == len(movies)


@pytest.fixture
def kafka_host():
    kafka = KafkaContainer()
    kafka.start()
    yield kafka.get_bootstrap_server()
    kafka.stop(force=True)


def test_kafka_streaming(spark: SparkSession, weaviate_client: weaviate.WeaviateClient, tmp_path, kafka_host):
    weaviate_client.collections.create("Article", properties=[
        Property(name="title", data_type=DataType.TEXT),
        Property(name="keywords", data_type=DataType.TEXT_ARRAY),
        Property(name="bool", data_type=DataType.BOOL),
        Property(name="someint", data_type=DataType.INT),
        Property(name="anotherString", data_type=DataType.TEXT),
        Property(name="floatyfloat", data_type=DataType.NUMBER),
    ])
    producer = KafkaProducer(bootstrap_servers=[kafka_host],
                             value_serializer=lambda m: json.dumps(m).encode('ascii'))

    for i in range(100):
        kafka_result = producer.send('weaviate-test', {
            "title": f"{i}",
            "keywords": ["article"] if i == 1 else None,
            "bool": True, "someint": 1, "anotherString": None,
            "floatyfloat": 0.12345,
        })
        kafka_result.get(timeout=60)

    spark_schema = StructType([
        StructField('title', StringType(), True),
        StructField('keywords', ArrayType(StringType()), True),
        StructField('bool', BooleanType(), True),
        StructField('someint', IntegerType(), True),
        StructField('anotherString', StringType(), True),
        StructField('floatyfloat', DoubleType(), True),
    ])
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_host) \
        .option("subscribe", "weaviate-test") \
        .option("startingOffsets", "earliest") \
        .option("batchSize", 105) \
        .load() \
        .select(from_json(col("value").cast("string"), spark_schema).alias("parsed_value")) \
        .select(col("parsed_value.*"))

    write_stream = (
        df.writeStream
        .format("io.weaviate.spark.Weaviate")
        .option("scheme", "http")
        .option("host", "localhost")
        .option("port", "8080")
        .option("grpc:host", "localhost")
        .option("grpc:port", "50051")
        .option("className", "Article")
        .option("checkpointLocation", tmp_path.absolute())
        .outputMode("append")
        .start()
    )
    write_stream.processAllAvailable()
    result = weaviate_client.collections.use("Article").aggregate.over_all(total_count=True)
    assert result.total_count == 100


def test_kafka_streaming_event_data(spark: SparkSession, weaviate_client: weaviate.WeaviateClient, tmp_path, kafka_host):
    weaviate_client.collections.create(event_collection, description=event_description, properties=event_properties)
    producer = KafkaProducer(bootstrap_servers=[kafka_host],
                             value_serializer=lambda m: json.dumps(m).encode('ascii'))

    basepath = path.dirname(__file__)
    events_path = path.abspath(path.join(basepath, "events.json"))
    with open(events_path) as f:
        events = json.loads(f.read())
    for event in events:
        kafka_result = producer.send('weaviate-test', event)
        kafka_result.get(timeout=60)

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_host) \
        .option("subscribe", "weaviate-test") \
        .option("startingOffsets", "earliest") \
        .load() \
        .select(from_json(col("value").cast("string"), spark_event_schema).alias("parsed_value")) \
        .select(col("parsed_value.*"))

    write_stream = (
        df.writeStream
        .format("io.weaviate.spark.Weaviate")
        .option("scheme", "http")
        .option("host", "localhost")
        .option("port", "8080")
        .option("grpc:host", "localhost")
        .option("grpc:port", "50051")
        .option("className", "Event")
        .option("checkpointLocation", tmp_path.absolute())
        .option("id", "id_column")
        .outputMode("append")
        .start()
    )
    write_stream.processAllAvailable()
    result = weaviate_client.collections.use(event_collection).aggregate.over_all(total_count=True)
    events_uuids = set([e["id_column"] for e in events])
    assert result.total_count == len(events_uuids)

def test_kafka_person_data(spark: SparkSession, weaviate_client: weaviate.WeaviateClient, tmp_path, kafka_host):
    weaviate_client.collections.create(person_collection, properties=person_properties)
    producer = KafkaProducer(bootstrap_servers=[kafka_host],
                             value_serializer=lambda m: json.dumps(m).encode('ascii'))

    basepath = path.dirname(__file__)
    people_path = path.abspath(path.join(basepath, "people.json"))
    with open(people_path) as f:
        people = json.loads(f.read())
    for person in people:
        kafka_result = producer.send('weaviate-test', person)
        kafka_result.get(timeout=60)

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_host) \
        .option("subscribe", "weaviate-test") \
        .option("startingOffsets", "earliest") \
        .load() \
        .select(from_json(col("value").cast("string"), spark_person_schema).alias("parsed_value")) \
        .select(col("parsed_value.*"))

    write_stream = (
        df.writeStream
        .format("io.weaviate.spark.Weaviate")
        .option("scheme", "http")
        .option("host", "localhost")
        .option("port", "8080")
        .option("grpc:host", "localhost")
        .option("grpc:port", "50051")
        .option("className", "Person")
        .option("checkpointLocation", tmp_path.absolute())
        .option("id", "id_column")
        .outputMode("append")
        .start()
    )
    write_stream.processAllAvailable()
    result = weaviate_client.collections.use(person_collection).aggregate.over_all(total_count=True)
    person_uuids = set([e["id_column"] for e in people])
    assert result.total_count == len(person_uuids)

def test_kafka_streaming_byov_data(spark: SparkSession, weaviate_client: weaviate.WeaviateClient, tmp_path, kafka_host):
    weaviate_client.collections.create(byov_collection, description=byov_description, properties=byov_properties)
    producer = KafkaProducer(bootstrap_servers=[kafka_host],
                             value_serializer=lambda m: json.dumps(m).encode('ascii'))

    basepath = path.dirname(__file__)
    events_path = path.abspath(path.join(basepath, "byov.json"))
    with open(events_path) as f:
        events = json.loads(f.read())
    for event in events:
        kafka_result = producer.send('weaviate-test', event)
        kafka_result.get(timeout=60)

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_host) \
        .option("subscribe", "weaviate-test") \
        .option("startingOffsets", "earliest") \
        .load() \
        .select(from_json(col("value").cast("string"), spark_byov_schema).alias("parsed_value")) \
        .select(col("parsed_value.*"))

    write_stream = (
        df.writeStream
        .format("io.weaviate.spark.Weaviate")
        .option("scheme", "http")
        .option("host", "localhost")
        .option("port", "8080")
        .option("grpc:host", "localhost")
        .option("grpc:port", "50051")
        .option("className", "BringYourOwnVector")
        .option("checkpointLocation", tmp_path.absolute())
        .option("id", "id_column")
        .option("vector", "embedding")
        .outputMode("append")
        .start()
    )
    write_stream.processAllAvailable()
    collection = weaviate_client.collections.use(byov_collection)
    assert len(collection.query.fetch_objects().objects) == 2
    obj = collection.query.fetch_object_by_id("00000000-0000-0000-0000-000000000001", include_vector=True)
    assert obj.vector["default"] == pytest.approx([0.001, 0.002])
    obj = collection.query.fetch_object_by_id("00000000-0000-0000-0000-000000000002", include_vector=True)
    assert obj.vector["default"] == pytest.approx([0.111, 0.222])
