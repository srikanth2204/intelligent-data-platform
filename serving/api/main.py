#!/usr/bin/env python3
"""
FastAPI high-performance serving layer.
Loads the MLflow model dynamically, validates incoming payloads using Pydantic,
and provides prediction, health diagnostics, and latency metrics.
"""

import os
import sys
import time
import logging
import json
import threading
from typing import Dict, Any, Optional
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

import mlflow.sklearn
import numpy as np

# Structured Logging Config
logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "logger": "%(name)s", "message": %(message)s}',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("serving_api")


class TransactionPayload(BaseModel):
    """Transaction input structure validation schema."""
    transaction_id: str = Field(..., description="Unique transaction UUID", example="9d08e5e1-5e26-4e4b-9721-c5ad119169aa")
    user_id: str = Field(..., description="Target User identifier", example="usr_87412")
    amount: float = Field(..., description="Monetary value in USD", gt=0.0, example=250.50)
    tx_count_24h: int = Field(..., description="Transactions count in past 24 hours", ge=1, example=3)
    is_card_present: bool = Field(..., description="Is card physically present during transaction", example=True)


class ModelContainer:
    """Thread-safe dynamic loader for MLflow models."""
    def __init__(self):
        self.model: Any = None
        self.model_version: str = "Unknown"
        self._lock = threading.Lock()

    def load_model(self) -> None:
        tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
        model_name = os.getenv("MLFLOW_MODEL_NAME", "TransactionAnomalyDetector")
        
        mlflow.set_tracking_uri(tracking_uri)
        
        logger.info(json.dumps({
            "event": "loading_production_model",
            "model_name": model_name,
            "tracking_uri": tracking_uri
        }))
        
        try:
            # Try to load staging/production stage version
            model_uri = f"models://{model_name}/Staging"
            loaded = mlflow.sklearn.load_model(model_uri)
            
            with self._lock:
                self.model = loaded
                self.model_version = "Staging"
                
            logger.info(json.dumps({
                "event": "model_load_success",
                "stage": "Staging"
            }))
        except Exception as e:
            logger.warning(json.dumps({
                "event": "staging_model_load_failed",
                "error": str(e),
                "message": "Attempting local fallback mock model creation"
            }))
            # Fallback mock classifier if MLflow Registry is unreachable during local docker initialization
            from sklearn.ensemble import IsolationForest
            mock_clf = IsolationForest(contamination=0.02, random_state=42)
            # fit on simple dummy data
            dummy_x = np.random.randn(10, 3)
            mock_clf.fit(dummy_x)
            
            with self._lock:
                self.model = mock_clf
                self.model_version = "Mock-Fallback"
                
            logger.info(json.dumps({"event": "mock_model_loaded_successfully"}))


model_container = ModelContainer()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Load model on startup
    model_container.load_model()
    yield
    # Clean up operations on shutdown if any
    pass

app = FastAPI(
    title="Intelligent Data Platform - Real-time Inference Service",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/health", status_code=status.HTTP_200_OK)
async def health_check() -> Dict[str, Any]:
    """Provides comprehensive health diagnostic status of service and sub-systems."""
    model_ready = model_container.model is not None
    return {
        "status": "healthy" if model_ready else "degraded",
        "timestamp": time.time(),
        "model_engine": {
            "loaded": model_ready,
            "version_tag": model_container.model_version
        },
        "system": {
            "python_version": sys.version,
            "platform": sys.platform
        }
    }


@app.post("/predict", status_code=status.HTTP_200_OK)
async def predict_anomaly(payload: TransactionPayload) -> Dict[str, Any]:
    """
    Scores card transactions in real-time, predicting likelihood of fraud anomaly.
    """
    if not model_container.model:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Model is not initialized."
        )
        
    start_time = time.time()
    
    # 1. Transform Pydantic inputs to numpy array matching feature columns
    # Features: [amount, tx_count_24h, is_card_present]
    features = np.array([[
        payload.amount,
        payload.tx_count_24h,
        float(payload.is_card_present)
    ]])
    
    try:
        # 2. Score with Isolation Forest
        # Output: 1 for normal, -1 for anomaly.
        raw_pred = model_container.model.predict(features)[0]
        decision_score = model_container.model.decision_function(features)[0]
        
        is_anomaly = bool(raw_pred == -1)
        # Normalize decision score to representing an anomaly score/probability
        # For Isolation Forest, negative values are anomalies, positive are normal.
        # Scale anomaly score: higher = more anomalous.
        anomaly_score = float(-decision_score)
        
        latency_ms = (time.time() - start_time) * 1000
        
        response = {
            "transaction_id": payload.transaction_id,
            "is_anomaly": is_anomaly,
            "anomaly_score": round(anomaly_score, 4),
            "model_version": model_container.model_version,
            "latency_ms": round(latency_ms, 2)
        }
        
        # Performance/Audit logging
        logger.info(json.dumps({
            "event": "transaction_scored",
            "transaction_id": payload.transaction_id,
            "is_anomaly": is_anomaly,
            "latency_ms": round(latency_ms, 2)
        }))
        
        return response
        
    except Exception as e:
        logger.error(json.dumps({
            "event": "inference_failure",
            "transaction_id": payload.transaction_id,
            "error": str(e)
        }))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Inference pipeline execution error: {str(e)}"
        )


@app.post("/model/reload", status_code=status.HTTP_200_OK)
async def reload_model() -> Dict[str, str]:
    """Allows manual trigger to refresh the in-memory registered model from MLflow registry."""
    model_container.load_model()
    return {"message": f"Successfully reloaded model. Loaded version: {model_container.model_version}"}


# Global exception wrapper override for uniform corporate outputs
@app.exception_handler(Exception)
async def validation_exception_handler(request, exc):
    logger.error(json.dumps({
        "event": "unhandled_api_error",
        "path": request.url.path,
        "error": str(exc)
    }))
    return JSONResponse(
        status_code=500,
        content={"detail": "An internal platform error has occurred."}
    )
