#!/usr/bin/env python3
"""
ML pipeline training an Isolation Forest for real-time anomaly detection.
Implements data drift monitoring via Kolmogorov-Smirnov test, evaluation metrics
logging, and model registration inside MLflow Model Registry.
"""

import os
import sys
import logging
import json
import numpy as np
import pandas as pd
from typing import Dict, Any, Tuple
from datetime import datetime, timezone

from sklearn.ensemble import IsolationForest
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, roc_auc_score, precision_recall_fscore_support
import scipy.stats as stats
import joblib

import mlflow
import mlflow.sklearn
from mlflow.tracking import MlflowClient

# Configure structured logging
logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "logger": "%(name)s", "message": %(message)s}',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("ml_training_pipeline")


def detect_data_drift(
    reference_data: np.ndarray,
    current_data: np.ndarray,
    feature_name: str,
    alpha: float = 0.05
) -> Dict[str, Any]:
    """
    Performs Kolmogorov-Smirnov statistical test to detect distribution drift.

    Args:
        reference_data: Historical baseline feature array.
        current_data: Incoming production feature array.
        feature_name: Name of the feature being monitored.
        alpha: Statistical significance threshold.
    """
    ks_stat, p_value = stats.ks_2samp(reference_data, current_data)
    drift_detected = bool(p_value < alpha)
    
    logger.info(json.dumps({
        "event": "data_drift_analysis",
        "feature": feature_name,
        "ks_stat": round(ks_stat, 4),
        "p_value": round(p_value, 6),
        "drift_detected": drift_detected
    }))
    
    return {
        "feature": feature_name,
        "ks_stat": float(ks_stat),
        "p_value": float(p_value),
        "drift_detected": drift_detected
    }


def load_dataset() -> Tuple[pd.DataFrame, pd.Series]:
    """
    Simulates loading data from Snowflake or Delta Lake.
    Falls back to generating a realistic training dataframe if database is offline.
    """
    logger.info(json.dumps({"event": "loading_training_data"}))
    
    # Generate representative dataset
    n_samples = 10000
    np.random.seed(42)
    
    # Normal data
    normal_amount = np.random.exponential(scale=50.0, size=int(n_samples * 0.98))
    normal_tx_count = np.random.poisson(lam=3.0, size=int(n_samples * 0.98)) + 1
    normal_card_present = np.random.binomial(n=1, p=0.7, size=int(n_samples * 0.98))
    
    # Anomalous data
    anomaly_amount = np.random.uniform(low=2000.0, high=15000.0, size=int(n_samples * 0.02))
    anomaly_tx_count = np.random.poisson(lam=12.0, size=int(n_samples * 0.02)) + 1
    anomaly_card_present = np.random.binomial(n=1, p=0.1, size=int(n_samples * 0.02))
    
    amounts = np.concatenate([normal_amount, anomaly_amount])
    tx_counts = np.concatenate([normal_tx_count, anomaly_tx_count])
    card_present_flags = np.concatenate([normal_card_present, anomaly_card_present])
    
    # Labels: 1 for normal, -1 for anomaly (IsolationForest standard)
    labels = np.concatenate([np.ones(int(n_samples * 0.98)), -1 * np.ones(int(n_samples * 0.02))])
    
    df = pd.DataFrame({
        "amount": amounts,
        "tx_count_24h": tx_counts,
        "is_card_present": card_present_flags
    })
    
    # Map back labels to typical binary flag for standard metric calculations
    # 0 = normal, 1 = anomaly
    y = pd.Series(np.where(labels == -1, 1, 0))
    
    return df, y


def train_model(
    mlflow_tracking_uri: str,
    experiment_name: str,
    model_name: str
) -> None:
    """
    Trains the Isolation Forest, runs drift checks, logs to MLflow, and registers model.
    """
    mlflow.set_tracking_uri(mlflow_tracking_uri)
    mlflow.set_experiment(experiment_name)
    
    # 1. Load Data
    X, y = load_dataset()
    
    # Simulate a drift check against older baseline data
    # Create simulated "old" reference baseline with slightly different mean
    reference_amount = np.random.exponential(scale=45.0, size=5000)
    drift_metrics = detect_data_drift(reference_amount, X["amount"].values, "amount")
    
    # Split
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)
    
    # IsolationForest hyperparameters
    contamination = 0.02
    n_estimators = 150
    max_samples = 'auto'
    
    with mlflow.start_run() as run:
        logger.info(json.dumps({"event": "mlflow_run_started", "run_id": run.info.run_id}))
        
        # Log parameters
        mlflow.log_params({
            "contamination": contamination,
            "n_estimators": n_estimators,
            "max_samples": max_samples,
            "algorithm": "IsolationForest"
        })
        
        # Log Drift Metrics
        mlflow.log_metrics({
            "drift_ks_stat": drift_metrics["ks_stat"],
            "drift_p_value": drift_metrics["p_value"],
            "drift_detected": float(drift_metrics["drift_detected"])
        })
        
        # 2. Train Isolation Forest
        # Convert true labels (0 normal, 1 anomaly) to IsolationForest predictions (1 normal, -1 anomaly)
        clf = IsolationForest(
            contamination=contamination,
            n_estimators=n_estimators,
            max_samples=max_samples,
            random_state=42,
            n_jobs=-1
        )
        
        clf.fit(X_train)
        
        # 3. Evaluate Model
        # Predict: 1 = normal, -1 = anomaly. Convert to 0 normal, 1 anomaly.
        raw_preds = clf.predict(X_test)
        y_pred = np.where(raw_preds == -1, 1, 0)
        
        # Calculate decision function scores (lower score means more anomalous)
        scores = clf.decision_function(X_test)
        # Convert decision scores into an anomaly probability representation
        anomaly_scores = -scores
        
        precision, recall, f1, _ = precision_recall_fscore_support(y_test, y_pred, average='binary')
        try:
            auc = roc_auc_score(y_test, anomaly_scores)
        except ValueError:
            auc = 0.5
            
        logger.info(json.dumps({
            "event": "evaluation_metrics",
            "precision": round(precision, 4),
            "recall": round(recall, 4),
            "f1_score": round(f1, 4),
            "roc_auc": round(auc, 4)
        }))
        
        # Log metrics
        mlflow.log_metrics({
            "precision": precision,
            "recall": recall,
            "f1_score": f1,
            "roc_auc": auc
        })
        
        # Save classification report as a text artifact
        report = classification_report(y_test, y_pred)
        with open("classification_report.txt", "w") as f:
            f.write(report)
        mlflow.log_artifact("classification_report.txt")
        os.remove("classification_report.txt")
        
        # 4. Serialize and Log Model Artifact
        mlflow.sklearn.log_model(
            sk_model=clf,
            artifact_path="anomaly-detector-model",
            registered_model_name=model_name
        )
        
        logger.info(json.dumps({
            "event": "model_logged_and_registered",
            "model_name": model_name
        }))

    # Transition the newly registered version to "Staging" in the Registry
    client = MlflowClient()
    latest_versions = client.get_latest_versions(model_name, stages=["None"])
    if latest_versions:
        latest_version = latest_versions[0].version
        client.transition_model_version_stage(
            name=model_name,
            version=latest_version,
            stage="Staging"
        )
        logger.info(json.dumps({
            "event": "model_stage_transitioned",
            "version": latest_version,
            "new_stage": "Staging"
        }))


if __name__ == "__main__":
    TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
    EXPERIMENT = os.getenv("MLFLOW_EXPERIMENT_NAME", "Fintech_Anomaly_Detection")
    MODEL_NAME = os.getenv("MLFLOW_MODEL_NAME", "TransactionAnomalyDetector")
    
    train_model(TRACKING_URI, EXPERIMENT, MODEL_NAME)
