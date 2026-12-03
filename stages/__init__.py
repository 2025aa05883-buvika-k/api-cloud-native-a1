from stages.ingestion import ingest_data
from stages.preprocessing import show_basic_stats, impute_missing, normalize_data, preprocess_data
from stages.eda import (correlation_analysis, categorical_analysis, visualize,
                        bin_features, encode_features, feature_importance, run_eda)
