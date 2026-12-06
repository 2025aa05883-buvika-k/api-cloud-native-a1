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

import config  # noqa: E402
from results_store import record  # noqa: E402
from utils import get_logger  # noqa: E402

BIN_SUFFIX = "_bin"
ORDINAL_TARGET = ["Low", "Medium", "High"]  # natural order of EngagementLevel
N_BINS = 4
ALPHA = 0.05
RANDOM_STATE = 42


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
    """Pearson correlation matrix + heatmap (numeric features and the ordinal-coded target)."""
    log = get_logger()
    frame = df.select_dtypes(include="number").copy()
    codes = _target_codes(df)
    if codes is not None:
        frame[config.TARGET_COL] = codes  # Low/Medium/High -> 0/1/2 so it appears in the heatmap
    corr = frame.corr(method="pearson")

    fig, ax = plt.subplots(figsize=(10, 8))
    mask = np.triu(np.ones(corr.shape, dtype=bool), k=1)  # show each pair once
    sns.heatmap(corr, mask=mask, annot=True, fmt=".2f", cmap="coolwarm", vmin=-1, vmax=1,
                square=True, linewidths=0.5, ax=ax)
    ax.set_title("Pearson correlation (numeric features; target coded Low=0, Medium=1, High=2)")
    plt.setp(ax.get_xticklabels(), rotation=35, ha="right")
    _save(fig, "pearson_correlation_heatmap.png")

    pairs = pd.Series({(a, b): corr.loc[a, b] for a, b in combinations(corr.columns, 2)}, dtype=float)
    log.info(f"Pearson correlation matrix ({corr.shape[0]} numeric columns):\n{corr.round(2).to_string()}")
    if pairs.empty:
        log.info("Fewer than two numeric columns - no correlations to report")
        record("correlation", {"method": "pearson", "matrix": corr.round(4).to_dict(),
                               "strongest_pairs": [], "strong_pairs": []})
        return
    ranked = pairs.reindex(pairs.abs().sort_values(ascending=False).index)
    as_records = lambda series: [{"feature_1": a, "feature_2": b, "r": round(r, 4)} for (a, b), r in series.items()]
    record("correlation", {"method": "pearson", "threshold": 0.7, "matrix": corr.round(4).to_dict(),
                           "strongest_pairs": as_records(ranked.head(5)),
                           "strong_pairs": as_records(ranked[ranked.abs() > 0.7])})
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
    """Relations of every feature with the target.

    * chi-square + Cramer's V: categorical features and binned numeric features (*_bin) vs target
    * one-way ANOVA + eta-squared: continuous features vs target (numeric-vs-categorical)
    With ~40k rows nearly every p-value is tiny, so the effect size (V, eta^2) is what to read."""
    log = get_logger()
    target = config.TARGET_COL
    if df[target].nunique() > 10:
        log.warning(f"Target {target!r} has too many distinct values for chi-square / ANOVA; skipped")
        return
    continuous, categorical, bin_cols = _split_features(df)

    rows, chi_records = [], []
    for col in categorical + bin_cols:
        counts = pd.crosstab(df[col], df[target])
        counts = counts.loc[(counts.sum(axis=1) > 0).to_numpy(), (counts.sum(axis=0) > 0).to_numpy()]
        if min(counts.shape) < 2:
            continue
        chi2, p, dof, _ = chi2_contingency(counts)
        n = counts.to_numpy().sum()
        v = float(np.sqrt(chi2 / (n * (min(counts.shape) - 1))))
        rows.append({"feature": col, "type": "binned numeric" if col in bin_cols else "categorical",
                     "chi2": round(chi2, 2), "dof": dof, "p_value": _fmt_p(p),
                     "cramers_v": round(v, 4), "significant": p < ALPHA})
        chi_records.append({"feature": col, "type": rows[-1]["type"], "chi2": float(chi2), "dof": int(dof),
                            "p_value": float(p), "cramers_v": v, "significant": bool(p < ALPHA)})
    if rows:
        table = pd.DataFrame(rows).sort_values("cramers_v", ascending=False)
        log.info(f"Chi-square test of independence vs {target} (alpha={ALPHA}; "
                 f"Cramer's V < 0.1 = negligible association):\n{table.to_string(index=False)}")
    else:
        log.info("No categorical features available for chi-square")
    record("chi_square", {"target": target, "alpha": ALPHA,
                          "results": sorted(chi_records, key=lambda r: r["cramers_v"], reverse=True)})

    levels = _target_order(df)
    rows, anova_records = [], []
    for col in continuous:
        groups = [df.loc[df[target] == lvl, col].dropna() for lvl in levels]
        groups = [g for g in groups if len(g) > 1]
        if len(groups) < 2:
            continue
        f_stat, p = f_oneway(*groups)
        k, n = len(groups), sum(len(g) for g in groups)
        eta2 = (f_stat * (k - 1)) / (f_stat * (k - 1) + (n - k)) if np.isfinite(f_stat) else float("nan")
        rows.append({"feature": col, "F": round(f_stat, 2), "p_value": _fmt_p(p),
                     "eta_squared": round(eta2, 4), "significant": p < ALPHA})
        anova_records.append({"feature": col, "f_statistic": float(f_stat), "p_value": float(p),
                              "eta_squared": eta2, "significant": bool(p < ALPHA)})
    group_means = {}
    if rows:
        table = pd.DataFrame(rows).sort_values("eta_squared", ascending=False)
        log.info(f"One-way ANOVA: continuous feature vs {target}:\n{table.to_string(index=False)}")
        means = df.groupby(target)[continuous].mean().reindex(levels).round(3)
        group_means = means.to_dict(orient="index")
        log.info(f"Mean of each continuous feature by {target}:\n{means.to_string()}")
    record("anova", {"target": target, "alpha": ALPHA,
                     "results": sorted(anova_records, key=lambda r: r["eta_squared"], reverse=True),
                     "group_means": group_means})


# --------------------------------------------------------------------------- 1.4 visualization
def visualize(df: pd.DataFrame) -> None:
    """Univariate and bivariate charts (saved to reports/). Use the clean frame (real units)."""
    log = get_logger()
    sns.set_theme(style="whitegrid")
    target = config.TARGET_COL
    continuous, categorical, _ = _split_features(df)
    order = _target_order(df)
    saved = []

    if continuous:  # univariate: numeric
        fig, axes = _grid(len(continuous))
        for ax, col in zip(axes, continuous):
            whole_numbers = pd.api.types.is_integer_dtype(df[col]) and df[col].nunique() <= 50
            sns.histplot(df[col], discrete=whole_numbers, bins="auto" if whole_numbers else 20, ax=ax)
            ax.set(title=col, xlabel="", ylabel="Players")
        fig.suptitle("Univariate: distribution of numeric features")
        _save(fig, "univariate_numeric_histograms.png", rect=(0, 0, 1, 0.96))
        saved.append("univariate_numeric_histograms.png")

    cat_plus_target = categorical + [target]  # univariate: categorical (incl. the target)
    fig, axes = _grid(len(cat_plus_target))
    for ax, col in zip(axes, cat_plus_target):
        col_order = order if col == target else None
        sns.countplot(data=df, x=col, order=col_order, ax=ax)
        ax.set(title=col, xlabel="", ylabel="Players")
        ax.tick_params(axis="x", rotation=30)
    fig.suptitle("Univariate: counts of categorical features")
    _save(fig, "univariate_categorical_counts.png", rect=(0, 0, 1, 0.96))
    saved.append("univariate_categorical_counts.png")

    if continuous:  # bivariate: numeric vs target
        fig, axes = _grid(len(continuous))
        for ax, col in zip(axes, continuous):
            sns.boxplot(data=df, x=target, y=col, order=order, ax=ax)
            ax.set(title=f"{col} by {target}", xlabel="", ylabel="")
        fig.suptitle(f"Bivariate: numeric features by {target}")
        _save(fig, "bivariate_boxplots_by_target.png", rect=(0, 0, 1, 0.96))
        saved.append("bivariate_boxplots_by_target.png")

    if categorical:  # bivariate: categorical vs target (100% stacked bars)
        fig, axes = _grid(len(categorical))
        for ax, col in zip(axes, categorical):
            pct = (pd.crosstab(df[col], df[target], normalize="index")
                   .reindex(columns=order, fill_value=0).mul(100))
            pct.plot.bar(stacked=True, ax=ax, legend=False, rot=30)
            ax.set(title=f"{target} mix by {col}", xlabel="", ylabel="% of players")
        handles, labels = axes[0].get_legend_handles_labels()
        fig.legend(handles, labels, title=target, loc="lower center", ncol=len(labels))
        fig.suptitle(f"Bivariate: {target} mix by categorical feature")
        _save(fig, "bivariate_categorical_vs_target.png", rect=(0, 0.07, 1, 0.97))
        saved.append("bivariate_categorical_vs_target.png")

    if {"SessionsPerWeek", "AvgSessionDurationMinutes"} <= set(df.columns):  # bivariate: numeric vs numeric
        fig, ax = plt.subplots(figsize=(7, 4.5))
        sns.scatterplot(data=df, x="SessionsPerWeek", y="AvgSessionDurationMinutes", hue=target,
                        hue_order=order, alpha=0.2, s=12, ax=ax)
        ax.set(title="Session frequency vs duration", xlabel="Sessions per week",
               ylabel="Average session duration (minutes)")
        _save(fig, "session_frequency_vs_duration.png")
        saved.append("session_frequency_vs_duration.png")

    log.info(f"Saved {len(saved)} charts to {config.REPORTS_DIR.name}/: {', '.join(saved)}")


# --------------------------------------------------------------------------- 1.4 binning
def bin_features(df: pd.DataFrame) -> pd.DataFrame:
    """Equal-width binning (4 bins) of every continuous feature, added as <col>_bin columns.

    The bins are for EDA (chi-square / charts) only: encode_features drops them."""
    log = get_logger()
    result = df.copy()
    continuous, _, _ = _split_features(df)
    lines, saved = [], {}
    for col in continuous:
        result[f"{col}{BIN_SUFFIX}"] = pd.cut(df[col], bins=N_BINS, precision=2)
        counts = result[f"{col}{BIN_SUFFIX}"].value_counts(sort=False)
        saved[col] = [{"interval": str(interval), "count": int(n)} for interval, n in counts.items()]
        lines.append(f"  {col}: " + ", ".join(f"{interval}={n}" for interval, n in counts.items()))
    log.info(f"Equal-width binning ({N_BINS} bins) of {len(continuous)} numeric features:\n" + "\n".join(lines))
    record("binning", {"method": "equal-width", "bins": N_BINS, "features": saved})
    return result


# --------------------------------------------------------------------------- 1.4 encoding
def _encode_target(series: pd.Series) -> pd.Series:
    if pd.api.types.is_numeric_dtype(series):
        return series.astype("Int64")
    if set(series.dropna().unique()) <= set(ORDINAL_TARGET):
        return series.map({v: i for i, v in enumerate(ORDINAL_TARGET)}).astype("Int64")
    return pd.Series(LabelEncoder().fit_transform(series.astype(str)), index=series.index).astype("Int64")


def encode_features(df: pd.DataFrame) -> pd.DataFrame:
    """Target -> integers (Low=0, Medium=1, High=2); other categoricals -> one-hot. Drops *_bin."""
    log = get_logger()
    result = df.drop(columns=[c for c in df.columns if c.endswith(BIN_SUFFIX)])
    original_target = result[config.TARGET_COL]
    result[config.TARGET_COL] = _encode_target(original_target)
    mapping = None
    if not pd.api.types.is_numeric_dtype(original_target):
        mapping = dict(sorted({str(a): int(b) for a, b in zip(original_target, result[config.TARGET_COL])}.items(),
                              key=lambda item: item[1]))
    cat_cols = list(result.select_dtypes(exclude=["number", "bool"]).columns)
    levels = {c: sorted(str(v) for v in result[c].dropna().unique()) for c in cat_cols}
    result = pd.get_dummies(result, columns=cat_cols, dtype=int)
    log.info(f"Encoded target {config.TARGET_COL!r} as integers; one-hot encoded {cat_cols} -> "
             f"{result.shape[0]} rows x {result.shape[1]} columns")
    record("encoding", {"target": config.TARGET_COL, "target_mapping": mapping, "categorical_levels": levels,
                        "feature_columns": [c for c in result.columns if c != config.TARGET_COL],
                        "rows": result.shape[0], "columns": result.shape[1]})
    return result


# --------------------------------------------------------------------------- 1.4 feature importance
def feature_importance(df: pd.DataFrame) -> None:
    """Random-forest importance (impurity + permutation on a held-out 25 % test split)."""
    log = get_logger()
    X = df.drop(columns=[config.TARGET_COL] + [c for c in df.columns if c.endswith(BIN_SUFFIX)])
    y = df[config.TARGET_COL].astype(int)
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.25, stratify=y, random_state=RANDOM_STATE)

    model = RandomForestClassifier(n_estimators=100, random_state=RANDOM_STATE, n_jobs=-1)
    model.fit(X_train, y_train)
    accuracy = model.score(X_test, y_test)
    baseline = y_test.value_counts(normalize=True).max()

    impurity = pd.Series(model.feature_importances_, index=X.columns).sort_values(ascending=False)
    permuted = permutation_importance(model, X_test, y_test, n_repeats=3, random_state=RANDOM_STATE, n_jobs=-1)
    permutation = pd.Series(permuted.importances_mean, index=X.columns).sort_values(ascending=False)

    log.info(f"Random forest on {X.shape[1]} features: test accuracy {accuracy:.3f} "
             f"(always predicting the majority class gives {baseline:.3f})")
    log.info(f"Top 10 features by impurity importance:\n{impurity.head(10).round(4).to_string()}")
    log.info(f"Top 10 features by permutation importance (held-out data):\n{permutation.head(10).round(4).to_string()}")
    record("feature_importance", {"model": "RandomForestClassifier", "n_features": X.shape[1],
                                  "test_accuracy": accuracy, "majority_baseline": baseline,
                                  "impurity": impurity.round(5), "permutation": permutation.round(5)})

    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    for ax, series, title in ((axes[0], impurity, "Impurity importance"),
                              (axes[1], permutation, "Permutation importance (test set)")):
        top = series.head(10).iloc[::-1]
        ax.barh(top.index, top.values)
        ax.set_title(title)
    _save(fig, "feature_importance.png")


def run_eda(df: pd.DataFrame) -> None:
    """Convenience wrapper (used by tests / standalone runs): `df` = the clean, un-scaled frame."""
    correlation_analysis(df)
    categorical_analysis(bin_features(df))
    visualize(df)
    feature_importance(encode_features(df))
