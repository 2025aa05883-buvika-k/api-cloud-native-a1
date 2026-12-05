"""
DataOps pipeline (assignment item 1.5): a Prefect flow that automates items 1.2 - 1.4.

One Prefect task per activity, so every step shows up separately on the Prefect Cloud dashboard:

 ingest (1.2) -> basic-stats -> impute -> normalize                       (1.3 pre-processing)
 correlation(scaled) -> binning(clean) -> chi-square(binned)
        -> visualization(clean) -> encoding(scaled) -> feature-importance   (1.4 EDA)

"clean" = after imputation, original units. "scaled" = after min-max normalization.
Charts, bins and chi-square use the clean data so axes and bin edges are readable (hours, minutes,
years); correlation, encoding and feature importance use the scaled data.

Run once locally:        python pipeline.py
Schedule every 2 min:    python deploy.py      (keep it running; see README)
All activity is logged through the Prefect run logger and shown on the Prefect Cloud dashboard.
"""
from prefect import flow, task

import config
from stages import (bin_features, categorical_analysis, correlation_analysis,
                    encode_features, feature_importance, impute_missing, ingest_data,
                    normalize_data, show_basic_stats, visualize)
from utils import get_logger


@task(name="ingest", retries=1, retry_delay_seconds=5)
def ingest_task():
    return ingest_data()


@task(name="basic-stats")
def basic_stats_task(df):
    show_basic_stats(df)


@task(name="impute-missing")
def impute_task(df):
    return impute_missing(df)


@task(name="normalize")
def normalize_task(df):
    return normalize_data(df)


@task(name="correlation")
def correlation_task(df):
    correlation_analysis(df)


@task(name="chi-square")
def categorical_task(df):
    categorical_analysis(df)


@task(name="visualization")
def visualize_task(df):
    visualize(df)


@task(name="binning")
def binning_task(df):
    return bin_features(df)


@task(name="encoding")
def encoding_task(df):
    return encode_features(df)


@task(name="feature-importance")
def feature_importance_task(df):
    feature_importance(df)


@flow(name=config.FLOW_NAME, log_prints=True)
def ds_pipeline():
    log = get_logger()
    log.info("Pipeline started")

    raw = ingest_task()
    basic_stats_task(raw)
    clean = impute_task(raw)
    scaled = normalize_task(clean)

    correlation_task(scaled)
    binned = binning_task(clean)
    categorical_task(binned)
    visualize_task(clean)
    encoded = encoding_task(scaled)
    feature_importance_task(encoded)

    log.info("Pipeline finished successfully")


if __name__ == "__main__":
    ds_pipeline()
