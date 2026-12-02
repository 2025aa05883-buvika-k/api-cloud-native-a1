"""
PIPELINE (Prefect flow)                                    Owner: Person 3

Wires the three stages together. Teammates normally DON'T edit this file -
they edit their own file in stages/. Just keep the function signatures.

Run once locally:        python pipeline.py
Schedule every 2 min:    python deploy.py      (keep it running; see README)
"""
from prefect import flow, task

import config
from stages import ingest_data, preprocess_data, run_eda
from utils import get_logger


@task(name="ingest", retries=1, retry_delay_seconds=5)
def ingest_task():
    return ingest_data()


@task(name="preprocess")
def preprocess_task(df):
    return preprocess_data(df)


@task(name="eda")
def eda_task(df):
    run_eda(df)


@flow(name=config.FLOW_NAME, log_prints=True)
def ds_pipeline():
    log = get_logger()
    log.info("Pipeline started")
    df = ingest_task()
    df = preprocess_task(df)
    eda_task(df)
    log.info("Pipeline finished successfully")


if __name__ == "__main__":
    ds_pipeline()
