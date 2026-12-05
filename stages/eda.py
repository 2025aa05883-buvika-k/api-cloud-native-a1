"""
STAGE 3 - EXPLORATORY DATA ANALYSIS (assignment 1.4)       Owner: Member 2

Each function is its own Prefect task in pipeline.py, run in this order:
    correlation_analysis -> categorical_analysis -> visualize
    -> bin_features -> encode_features -> feature_importance

KEEP THE SIGNATURES; replace the bodies. Log findings with `log.info(...)`, save charts with
`_save(fig, "name.png")` (goes to reports/, git-ignored). Remove the `todo(...)` line once done.

    correlation_analysis(df) -> None       TODO: correlation coefficients (Pearson matrix + heatmap)
    categorical_analysis(df) -> None       TODO: numeric-vs-categorical relations, chi-square tests
    visualize(df)            -> None       TODO: univariate + bivariate charts
    bin_features(df)         -> DataFrame  TODO: binning (equal-width and/or equal-frequency)
    encode_features(df)      -> DataFrame  TODO: encode categoricals (e.g. one-hot), keep the target column
    feature_importance(df)   -> None       TODO: feature importance (e.g. RandomForest); df is the ENCODED frame
"""
import matplotlib

matplotlib.use("Agg")  # headless: no display needed inside the pipeline
import matplotlib.pyplot as plt  # noqa: E402,F401
import pandas as pd  # noqa: E402

import config  # noqa: E402,F401
from utils import get_logger, todo  # noqa: E402,F401
from itertools import combinations
from scipy.stats import chi2_contingency
import seaborn as sns
log = get_logger()

from sklearn.preprocessing import LabelEncoder
from sklearn.ensemble import RandomForestClassifier

def _save(fig, name: str) -> None:
    fig.tight_layout()
    fig.savefig(config.REPORTS_DIR / name, dpi=120)
    plt.close(fig)


def correlation_analysis(df: pd.DataFrame) -> None:
    df1 = df.select_dtypes(exclude=['object', 'string'])
    pearson_corr = df1.corr(method='pearson')

    sns.heatmap(pearson_corr,annot=True,cmap='coolwarm', vmin=-1, vmax=1,fmt='.2f')

    high_corr = pearson_corr.unstack()
    high_corr = high_corr[(high_corr > 0.7) & (high_corr < 1.0)]
    cols = high_corr.reset_index().iloc[:, :2]
    if len(high_corr) > 0:
        log.info(f"Pearson Correlation significant (> 0.7) for: {[cols.iloc[i,0] + ' & ' + cols.iloc[i,1] for i in range(len(cols))]}")
    else: log.info(r"No columns share significant correlation. Pearson Correlation < 0.7")
    _save(plt.gcf(), "pearson_correlation_heatmap.png")


def categorical_analysis(df: pd.DataFrame) -> None:
    categorical_cols = ["Gender", "Location", "GameGenre","GameDifficulty", "InGamePurchases", "EngagementLevel"]

    for first, second in combinations(categorical_cols, 2):
        counts = pd.crosstab(df[first], df[second])

        if min(counts.shape) < 2:
            continue

        chi2, p_value, _, _ = chi2_contingency(counts)
        log.info(f"{first} vs {second} — χ² = {chi2:.2f}, p = {p_value:.4g}")

def visualize(df: pd.DataFrame) -> None:
    df1 = df.copy()
    fig, ax = plt.subplots(figsize=(7, 4))
    sns.countplot(data=df1, x="GameDifficulty", ax=ax)
    ax.set(title="Players by game difficulty",xlabel="Game difficulty",ylabel="Player count")
    _save(fig, "Game_difficulty.png")

    fig, ax = plt.subplots(figsize=(7, 4))
    sns.scatterplot(data=df1,x="SessionsPerWeek",y="AvgSessionDurationMinutes",alpha=0.15,s=12,ax=ax)
    ax.set(title="Session frequency vs duration",xlabel="Sessions per week",ylabel="Average session duration (minutes)")
    _save(fig, "session_frequency_vs_duration.png")

    genre_pct = (pd.crosstab(df["GameGenre"], df["EngagementLevel"], normalize="index").reindex(columns=["Low", "Medium", "High"], fill_value=0).mul(100))

    fig, ax = plt.subplots(figsize=(8, 4))
    genre_pct.plot.bar(stacked=True, rot=30, ax=ax)
    ax.set(title="Engagement mix by genre",xlabel="Game genre",ylabel="Players within genre (%)",)
    ax.legend(title="Engagement")
    _save(fig, "engagement_mix_by_genre.png")


def bin_features(df: pd.DataFrame) -> pd.DataFrame:
    df1 = df.copy()
    numeric_cols = df1.select_dtypes(include="number").columns
    numeric_cols = numeric_cols.drop(["PlayerID","InGamePurchases"], errors="ignore")

    for column in numeric_cols:
        df1[f"{column}_bin"] = pd.cut(df1[column], bins=4)

    return df1

def encode_features(df: pd.DataFrame) -> pd.DataFrame:
    df["EngagementLevel"] = df["EngagementLevel"].map({"Low": 0,"Medium": 1,"High": 2}).astype("Int64")

    categorical_cols = df.select_dtypes(include=["object", "string", "category"]).columns

    dummies = pd.get_dummies(df[categorical_cols], dtype=int)

    df.drop(columns=categorical_cols, inplace=True)
    df[dummies.columns] = dummies

    return df

def feature_importance(df: pd.DataFrame) -> None:
    X = df.drop(columns=["EngagementLevel", "PlayerID"], errors="ignore")
    y = df["EngagementLevel"].astype(int)

    model = RandomForestClassifier(n_estimators=100, random_state=42)
    model.fit(X, y)

    importance = pd.Series(model.feature_importances_, index=X.columns, name="Importance").sort_values(ascending=False)

    log.info(f"Top5 most important Features: {importance.head(5)}")


def run_eda(df: pd.DataFrame) -> None:
    """Convenience wrapper (used by tests / standalone runs)."""
    correlation_analysis(df)
    categorical_analysis(df)
    visualize(bin_features(df))
    feature_importance(encode_features(df))


