"""BigQuery connection and dataset setup."""
from __future__ import annotations

import os

from google.cloud import bigquery


def get_client() -> bigquery.Client:
    """Client for GCP_PROJECT_ID in BQ_LOCATION.

    Credentials come from GOOGLE_APPLICATION_CREDENTIALS (service account key mounted from ./secrets).
    """
    return bigquery.Client(project=os.environ["GCP_PROJECT_ID"], location=os.environ["BQ_LOCATION"])


def ensure_dataset(client: bigquery.Client, dataset_id: str, description: str = "") -> bigquery.Dataset:
    """Create the dataset in the client's location if missing; fail if it exists elsewhere."""
    dataset = bigquery.Dataset(f"{client.project}.{dataset_id}")
    dataset.location = client.location
    dataset.description = description
    dataset = client.create_dataset(dataset, exists_ok=True)
    # BigQuery cannot join tables across locations, so a mismatch must stop the run
    if dataset.location.lower() != client.location.lower():
        raise RuntimeError(f"Dataset {dataset_id} is in {dataset.location}, expected {client.location}")
    return dataset
