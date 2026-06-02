import pytest
from ingestion.kafka_producer import generate_transaction

def test_generate_transaction_keys():
    """Verify generated transaction dictionary contains all required fields."""
    tx = generate_transaction()
    required_keys = {
        "transaction_id",
        "user_id",
        "amount",
        "timestamp",
        "location",
        "device_id",
        "merchant_category",
        "card_present",
        "is_anomaly_ground_truth"
    }
    assert required_keys.issubset(tx.keys())

def test_generate_transaction_data_types():
    """Verify transaction data type casting validity."""
    tx = generate_transaction()
    assert isinstance(tx["transaction_id"], str)
    assert isinstance(tx["user_id"], str)
    assert isinstance(tx["amount"], float)
    assert isinstance(tx["timestamp"], str)
    assert isinstance(tx["location"], str)
    assert isinstance(tx["device_id"], str)
    assert isinstance(tx["merchant_category"], str)
    assert isinstance(tx["card_present"], bool)
    assert isinstance(tx["is_anomaly_ground_truth"], bool)

def test_generate_transaction_amount_positive():
    """Verify amount ranges match realistic models."""
    tx = generate_transaction()
    assert tx["amount"] > 0
