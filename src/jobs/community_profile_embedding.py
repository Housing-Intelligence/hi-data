
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    ArrayType,
    FloatType,
)
import time

BATCH_SIZE = 8

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()


SOURCE_TABLE = "dbt_databricks_hi.mart_rag.mart_community_all_rag"

TARGET_TABLE = "dbt_databricks_hi.mart_rag.community_profile_embeddings"

EMBEDDING_ENDPOINT = "databricks-qwen3-embedding-0-6b"

def generate_embeddings(texts):

    response = w.serving_endpoints.query(
        name=EMBEDDING_ENDPOINT,
        input=texts
    )

    results = sorted(
        response.data,
        key=lambda x: x.index
    )

    if len(results) != len(texts):
        raise RuntimeError(
            "Embedding result count does not match input count."
        )

    return [
        result.embedding
        for result in results
    ]

def main():

    spark = SparkSession.builder.getOrCreate()

    # 2. Read source table
    source_df = (
        spark.table(SOURCE_TABLE)
        .select(
            "community_id",
            "community_name",
            "community_description",
            "poi_description",
            "air_quality_description",
        )
        .filter(
            F.col("community_description").isNotNull()
            | F.col("poi_description").isNotNull()
            | F.col("air_quality_description").isNotNull()
        )
    )

    # 3. Define target schema
    target_schema = StructType([
        StructField("community_id", StringType(), True),
        StructField("community_name", StringType(), True),
        StructField("community_description", StringType(), True),
        StructField("poi_description", StringType(), True),
        StructField("air_quality_description", StringType(), True),
        StructField("community_embedding", ArrayType(FloatType()), True),
        StructField("poi_embedding", ArrayType(FloatType()), True),
        StructField("air_quality_embedding", ArrayType(FloatType()), True),
    ])

    # 4. Generate embeddings in batches
    output_rows = []
    batch = []

    def process_batch(rows):

        community_texts = [
            row["community_description"] or ""
            for row in rows
        ]

        poi_texts = [
            row["poi_description"] or ""
            for row in rows
        ]

        air_quality_texts = [
            row["air_quality_description"] or ""
            for row in rows
        ]

        # Combine all three text columns into one request
        all_texts = (
            community_texts
            + poi_texts
            + air_quality_texts
        )

        # Skip empty texts
        valid_positions = [
            i for i, text in enumerate(all_texts)
            if text.strip()
        ]

        valid_texts = [
            all_texts[i]
            for i in valid_positions
        ]

        # Generate embeddings with one API call
        all_vectors = [None] * len(all_texts)

        if valid_texts:
            valid_vectors = generate_embeddings(valid_texts)

            for position, vector in zip(valid_positions, valid_vectors):
                all_vectors[position] = [
                    float(x) for x in vector
                ]

        # Split vectors into three groups
        batch_size = len(rows)

        community_vectors = all_vectors[:batch_size]

        poi_vectors = all_vectors[
            batch_size:batch_size * 2
        ]

        air_quality_vectors = all_vectors[
            batch_size * 2:
        ]

        for row, community_vector, poi_vector, air_quality_vector in zip(
            rows,
            community_vectors,
            poi_vectors,
            air_quality_vectors,
        ):

            output_rows.append((
                str(row["community_id"]),
                row["community_name"],
                row["community_description"],
                row["poi_description"],
                row["air_quality_description"],
                community_vector,
                poi_vector,
                air_quality_vector,
            ))

        time.sleep(1)

    for row in source_df.toLocalIterator():

        batch.append(row)

        if len(batch) >= BATCH_SIZE:
            process_batch(batch)
            batch = []

    if batch:
        process_batch(batch)

    # 5. Create DataFrame
    embedding_df = spark.createDataFrame(
        output_rows,
        schema=target_schema,
    )

    # 6. Save as a new Delta table
    (
        embedding_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(TARGET_TABLE)
    )

    print("Embedding generation completed.")
    print(f"Target table: {TARGET_TABLE}")
    print(f"Total records: {embedding_df.count()}")


if __name__ == "__main__":
    main()
