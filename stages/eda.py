"""
STAGE 3 - EXPLORATORY DATA ANALYSIS                        Owner: Person 2

CONTRACT (do not change the signature):
    run_eda(df: DataFrame) -> None

Assignment checklist (1.4): correlation coefficients, numeric/categorical
relationships, binning, encoding, feature importance, univariate and bivariate
charts. Charts are saved to reports/ (git-ignored) and findings are logged.
"""
import matplotlib

matplotlib.use("Agg")  # no display needed (runs headless in the pipeline)
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns
from sklearn.ensemble import RandomForestClassifier, RandomForestRegressor

import config
from utils import get_logger


def _save(fig, name: str) -> None:
    fig.tight_layout()
    fig.savefig(config.REPORTS_DIR / name, dpi=120)
    plt.close(fig)


def run_eda(df: pd.DataFrame) -> None:
    log = get_logger()
    target = config.TARGET_COL
    num_cols = df.select_dtypes(include="number").columns.drop(target, errors="ignore").tolist()
    cat_cols = df.select_dtypes(exclude="number").columns.tolist()

    # 1. Correlation coefficients (numeric)
    corr = df.select_dtypes(include="number").corr()
    log.info(f"Correlation matrix:\n{corr.round(3).to_string()}")
    fig, ax = plt.subplots(figsize=(7, 5))
    sns.heatmap(corr, annot=True, fmt=".2f", cmap="coolwarm", ax=ax)
    _save(fig, "correlation_heatmap.png")

    # 2. Univariate: histograms of numeric features, counts of categorical
    n = max(len(num_cols), 1)
    fig, axes = plt.subplots(1, n, figsize=(4 * n, 3), squeeze=False)
    for ax, col in zip(axes[0], num_cols):
        sns.histplot(df[col], kde=True, ax=ax)
    _save(fig, "univariate_numeric.png")
    for col in cat_cols:
        fig, ax = plt.subplots(figsize=(5, 3))
        sns.countplot(x=col, data=df, ax=ax)
        _save(fig, f"univariate_{col}.png")

    # 3. Bivariate: numeric feature vs target, categorical vs numeric
    if target in df.columns and num_cols:
        fig, ax = plt.subplots(figsize=(5, 4))
        sns.boxplot(x=target, y=num_cols[0], data=df, ax=ax)
        _save(fig, f"bivariate_{num_cols[0]}_vs_{target}.png")
    if cat_cols and num_cols:
        grp = df.groupby(cat_cols[0])[num_cols[0]].mean()
        log.info(f"Mean of '{num_cols[0]}' by '{cat_cols[0]}' (numeric vs categorical):\n{grp.to_string()}")

    # 4. Binning
    if num_cols:
        df = df.copy()
        df[f"{num_cols[0]}_bin"] = pd.cut(df[num_cols[0]], bins=4, labels=["low", "mid-low", "mid-high", "high"])
        log.info(f"Binned '{num_cols[0]}':\n{df[f'{num_cols[0]}_bin'].value_counts().to_string()}")

    # 5. Encoding (one-hot) + 6. Feature importance
    if target in df.columns:
        X = pd.get_dummies(df[num_cols + cat_cols], drop_first=False)
        y = df[target]
        is_clf = y.nunique() <= 10
        model = (RandomForestClassifier if is_clf else RandomForestRegressor)(n_estimators=100, random_state=42)
        model.fit(X, y)
        imp = pd.Series(model.feature_importances_, index=X.columns).sort_values(ascending=False)
        log.info(f"Encoded feature count: {X.shape[1]}")
        log.info(f"Feature importance (RandomForest):\n{imp.round(4).to_string()}")
        fig, ax = plt.subplots(figsize=(6, 4))
        imp.head(10)[::-1].plot.barh(ax=ax)
        _save(fig, "feature_importance.png")

    log.info(f"EDA complete. Charts saved to {config.REPORTS_DIR}")
