import pytest
from pyspark.sql import SparkSession
from transformation.spark_streaming_job import TRANSACTION_SCHEMA

@pytest.fixture(scope="module")
def spark():
    # Setup standard testing Spark Session
    s = SparkSession.builder \
        .master("local[1]") \
        .appName("SparkUnitTesting") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()
    yield s
    s.stop()

def test_schema_adherence(spark):
    """Verify mock json transaction matches the streaming parsing schema."""
    raw_json = """
    {
        "transaction_id": "9d08e5e1-5e26-4e4b-9721-c5ad119169aa",
        "user_id": "usr_87412",
        "amount": 250.50,
        "timestamp": "2026-06-02T13:28:54.000Z",
        "location": "US",
        "device_id": "dev-usr_87412",
        "merchant_category": "retail",
        "card_present": true,
        "is_anomaly_ground_truth": false
    }
    """
    
    # Create DataFrame from mock row
    df = spark.read.schema(TRANSACTION_SCHEMA).json(spark.sparkContext.parallelize([raw_json]))
    
    assert df.count() == 1
    row = df.first()
    assert row["transaction_id"] == "9d08e5e1-5e26-4e4b-9721-c5ad119169aa"
    assert row["user_id"] == "usr_87412"
    assert row["amount"] == 250.50
    assert row["location"] == "US"
    assert row["card_present"] is True
    assert row["is_anomaly_ground_truth"] is False
