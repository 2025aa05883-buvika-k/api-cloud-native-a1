"""
Exploratory data analysis (assignment item 1.4): correlation coefficients, relations between numeric
and categorical features, binning, encoding, feature importance, and univariate / bivariate charts.

Each function is its own Prefect task in pipeline.py. Order in the flow:

    normalize -> correlation_analysis(scaled)
    impute    -> bin_features(clean) -> categorical_analysis(binned)
    impute    -> visualize(clean)
    normalize -> encode_features(scaled) -> feature_importance(encoded)

Why this order
  * Pearson correlation does not change under min-max scaling, so it can use the scaled frame.
  * Bins, chi-square tests and charts use the CLEAN (un-scaled) frame so bin edges and chart axes
    are in real units (hours, minutes, years), not 0-1.
  * Chi-square works on raw categories (no encoding needed); numeric columns are binned first.
  * The *_bin columns are EDA-only. They never reach encoding / feature importance.

Rules: functions never modify the DataFrame they receive (they copy first). Every function gets its
logger INSIDE the function so messages land in the Prefect run log (a module-level logger would be
created outside the run and the messages would be lost). Charts go to reports/ via `_save`.

    correlation_analysis(df) -> None
    categorical_analysis(df) -> None
    visualize(df)            -> None
    bin_features(df)         -> DataFrame
    encode_features(df)      -> DataFrame   (keeps the target column, as integers)
    feature_importance(df)   -> None        (df is the ENCODED frame)
"""
from itertools import combinations

import matplotlib

matplotlib.use("Agg")  # headless: no display needed inside the pipeline
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import seaborn as sns  # noqa: E402
from scipy.stats import chi2_contingency, f_oneway  # noqa: E402
from sklearn.ensemble import RandomForestClassifier  # noqa: E402
from sklearn.inspection import permutation_importance  # noqa: E402
from sklearn.model_selection import train_test_split  # noqa: E402
from sklearn.preprocessing import LabelEncoder  # noqa: E402

import config  # noqa: E402,F401
from utils import get_logger, todo  # noqa: E402,F401
from itertools import combinations
from scipy.stats import chi2_contingency
import seaborn as sns
log = get_logger()

from sklearn.preprocessing import LabelEncoder
from sklearn.ensemble import RandomForestClassifier


# --------------------------------------------------------------------------- helpers
def _fmt_p(p: float) -> str:
    return "<0.001" if p < 0.001 else f"{p:.3f}"


def _save(fig, name: str, rect=(0, 0, 1, 1)) -> None:
    fig.tight_layout(rect=rect)
    fig.savefig(config.REPORTS_DIR / name, dpi=120)
    plt.close(fig)


def _split_features(df: pd.DataFrame):
    """Return (continuous, categorical, bin_cols) feature names, excluding the target.

    Binary 0/1 numeric columns (e.g. InGamePurchases) count as categorical."""
    feats = df.drop(columns=[config.TARGET_COL], errors="ignore")
    bin_cols = [c for c in feats.columns if c.endswith(BIN_SUFFIX)]
    feats = feats.drop(columns=bin_cols)
    numeric = feats.select_dtypes(include="number")
    binary = {c for c in numeric.columns if numeric[c].nunique() <= 2}
    continuous = [c for c in numeric.columns if c not in binary]
    categorical = [c for c in feats.columns if c in binary or c not in numeric.columns]
    return continuous, categorical, bin_cols


def _target_order(df: pd.DataFrame) -> list:
    values = list(df[config.TARGET_COL].dropna().unique())
    if set(values) <= set(ORDINAL_TARGET):
        return [v for v in ORDINAL_TARGET if v in values]
    return sorted(values, key=str)


def _target_codes(df: pd.DataFrame):
    """Target as numbers for correlation (ordinal Low<Medium<High), or None if not meaningful."""
    target = df[config.TARGET_COL]
    if pd.api.types.is_numeric_dtype(target):
        return target.astype(float)
    if set(target.dropna().unique()) <= set(ORDINAL_TARGET):
        return target.map({v: i for i, v in enumerate(ORDINAL_TARGET)}).astype(float)
    return None


def _grid(n: int, ncols: int = 3, cell=(4.6, 3.4)):
    nrows = max(1, -(-n // ncols))
    fig, axes = plt.subplots(nrows, ncols, figsize=(cell[0] * ncols, cell[1] * nrows))
    axes = np.atleast_1d(axes).ravel()
    for ax in axes[n:]:
        ax.set_visible(False)
    return fig, axes[:n]


# --------------------------------------------------------------------------- 1.4 correlation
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

    pairs = pd.Series({(a, b): corr.loc[a, b] for a, b in combinations(corr.columns, 2)}, dtype=float)
    log.info(f"Pearson correlation matrix ({corr.shape[0]} numeric columns):\n{corr.round(2).to_string()}")
    if pairs.empty:
        log.info("Fewer than two numeric columns - no correlations to report")
        return
    strong = pairs[pairs.abs() > 0.7]
    if len(strong):
        listing = ", ".join(f"{a} & {b} (r={r:.2f})" for (a, b), r in strong.items())
        log.info(f"Strong correlations (|r| > 0.7): {listing}")
    else:
        log.info("No feature pair has |r| > 0.7 (no strong linear correlation)")
    top = pairs.reindex(pairs.abs().sort_values(ascending=False).index).head(3)
    log.info("Three strongest pairs: " + ", ".join(f"{a} & {b} (r={r:.2f})" for (a, b), r in top.items()))


# --------------------------------------------------------------------------- 1.4 categorical / numeric vs target
def categorical_analysis(df: pd.DataFrame) -> None:
    categorical_cols = ["Gender", "Location", "GameGenre","GameDifficulty", "InGamePurchases", "EngagementLevel"]

    for first, second in combinations(categorical_cols, 2):
        counts = pd.crosstab(df[first], df[second])

        if min(counts.shape) < 2:
            continue

        chi2, p_value, _, _ = chi2_contingency(counts)
        log.info(f"{first} vs {second} — χ² = {chi2:.2f}, p = {p_value:.4g}")


# --------------------------------------------------------------------------- 1.4 visualization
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

    log.info(f"Saved {len(saved)} charts to {config.REPORTS_DIR.name}/: {', '.join(saved)}")


# --------------------------------------------------------------------------- 1.4 binning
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

# --------------------------------------------------------------------------- 1.4 feature importance
def feature_importance(df: pd.DataFrame) -> None:
    X = df.drop(columns=["EngagementLevel", "PlayerID"], errors="ignore")
    y = df["EngagementLevel"].astype(int)

    model = RandomForestClassifier(n_estimators=100, random_state=42)
    model.fit(X, y)

    importance = pd.Series(model.feature_importances_, index=X.columns, name="Importance").sort_values(ascending=False)

    log.info(f"Top5 most important Features: {importance.head(5)}")


def run_eda(df: pd.DataFrame) -> None:
    """Convenience wrapper (used by tests / standalone runs): `df` = the clean, un-scaled frame."""
    correlation_analysis(df)
    categorical_analysis(df)
    visualize(bin_features(df))
    feature_importance(encode_features(df))


