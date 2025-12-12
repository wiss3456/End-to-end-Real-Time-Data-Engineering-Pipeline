from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, monotonically_increasing_id, when
from pyspark.sql.types import StructType, StructField, StringType
import logging
from cassandra.cluster import Cluster

# Configuration du logging
logging.basicConfig(level=logging.INFO)

def create_spark_connection():
    try:
        s_conn = SparkSession.builder \
            .appName("SparkDataStreaming") \
            .config("spark.cassandra.connection.host", "cassandra") \
            .getOrCreate()

        s_conn.sparkContext.setLogLevel("ERROR")
        logging.info("Spark connection created successfully!")
        return s_conn

    except Exception as e:
        logging.error(f"Couldn't create the spark session due to exception {e}")
        return None

def create_cassandra_connection():
    try:
        cluster = Cluster(['cassandra'])
        session = cluster.connect()
        logging.info("Cassandra connection created successfully!")
        return session

    except Exception as e:
        logging.error(f"Could not create cassandra connection due to {e}")
        return None

def create_keyspace(session):
    session.execute("""
        CREATE KEYSPACE IF NOT EXISTS spark_streams
        WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'};
    """)
    logging.info("Keyspace created successfully!")

def create_table(session):
    session.execute("""
        CREATE TABLE IF NOT EXISTS spark_streams.created_users (
            id TEXT PRIMARY KEY,
            first_name TEXT,
            last_name TEXT,
            gender TEXT,
            address TEXT,
            post_code TEXT,
            email TEXT,
            username TEXT,
            registered_date TEXT,
            phone TEXT,
            picture TEXT
        );
    """)
    logging.info("Table created successfully!")

def connect_to_kafka(spark_conn):
    try:
        spark_df = (spark_conn.readStream
                    .format("kafka")
                    .option("kafka.bootstrap.servers", "broker:29092")
                    .option("subscribe", "users_created")
                    .option("startingOffsets", "earliest")
                    .option("failOnDataLoss", "false")
                    .load())

        logging.info("Kafka dataframe created successfully")
        return spark_df

    except Exception as e:
        logging.error(f"Kafka dataframe could not be created because: {e}")
        return None

def create_selection_df_from_kafka(spark_df):
    if spark_df is None:
        logging.error("Spark DF from Kafka is None → Kafka not reachable")
        return None

    schema = StructType([
        StructField("id", StringType(), True),  # nullable pour gérer génération
        StructField("first_name", StringType(), False),
        StructField("last_name", StringType(), False),
        StructField("gender", StringType(), False),
        StructField("address", StringType(), False),
        StructField("post_code", StringType(), False),
        StructField("email", StringType(), False),
        StructField("username", StringType(), False),
        StructField("registered_date", StringType(), False),
        StructField("phone", StringType(), False),
        StructField("picture", StringType(), False)
    ])

    sel = (
        spark_df
        .selectExpr("CAST(value AS STRING)")
        .select(from_json(col("value"), schema).alias("data"))
        .select("data.*")
    )

    return sel

if __name__ == "__main__":
    # Connexion Spark
    spark_conn = create_spark_connection()

    if spark_conn:
        # Connexion Kafka
        spark_df = connect_to_kafka(spark_conn)
        selection_df = create_selection_df_from_kafka(spark_df)

        if selection_df is None:
            logging.error("ERROR: selection_df is None → Kafka not reachable")
            exit(1)

        # Connexion Cassandra
        session = create_cassandra_connection()

        if session:
            create_keyspace(session)
            create_table(session)

            logging.info("Starting Spark Streaming...")

            # Fonction foreachBatch pour écrire dans Cassandra
            def write_to_cassandra(batch_df, batch_id):
                # Générer un id unique si id est manquant
                batch_df = batch_df.withColumn(
                    "id",
                    when(col("id").isNull(), monotonically_increasing_id().cast(StringType()))
                    .otherwise(col("id"))
                )

                batch_df.write \
                    .format("org.apache.spark.sql.cassandra") \
                    .mode("append") \
                    .options(table="created_users", keyspace="spark_streams") \
                    .save()

                logging.info(f"Batch {batch_id} written to Cassandra successfully")

            streaming_query = (selection_df.writeStream
                               .foreachBatch(write_to_cassandra)
                               .option("checkpointLocation", "/tmp/checkpoint")
                               .start())

            streaming_query.awaitTermination()
