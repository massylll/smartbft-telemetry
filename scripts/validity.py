#!/usr/bin/env python3
# Massyl Benarab

import importlib, os, site, subprocess, sys


def ensure_package(mod, pkg):
    try:
        importlib.import_module(mod); return
    except ImportError:
        pass
    print(f"[setup] installing {pkg} ...", flush=True)
    for extra in ([], ["--break-system-packages"]):
        r = subprocess.run([sys.executable, "-m", "pip", "install", "--user", "-q", pkg, *extra], capture_output=True, text=True)
        if r.returncode == 0: break
    else:
        sys.exit(f"[setup] could not install {pkg}:\n{r.stderr[-400:]}\nTry:  sudo apt-get update && sudo apt-get install -y python3-pip python3-numpy python3-pandas python3-sklearn")
    us = site.getusersitepackages()
    if us not in sys.path: sys.path.append(us)
    importlib.invalidate_caches(); importlib.import_module(mod)


for _m, _p in (("numpy", "numpy"), ("scipy", "scipy"), ("pandas", "pandas"), ("sklearn", "scikit-learn")): ensure_package(_m, _p)

import warnings, numpy as np, pandas as pd
from sklearn.discriminant_analysis import LinearDiscriminantAnalysis as LDA
from sklearn.impute import SimpleImputer
from sklearn.metrics import average_precision_score as aps, roc_auc_score as auc
from sklearn.model_selection import GroupKFold
from sklearn.pipeline import make_pipeline
warnings.filterwarnings("ignore")
N_PERMUTATIONS = int(os.environ.get("N_PERM", "200"))
FAULT_CLASSES = ["Failure-stop", "Crash", "Omission", "Timing", "Incorrect computation", "Authenticated Byzantine", "Byzantine"]
raw = pd.read_csv(os.environ["DL_GZ"])
feature_cols = [c for c in raw.columns if not c.startswith(("g_", "m_", "y_", "s_", "meta_")) and c not in ("pool_lat_lat", "batch_lat_lat")]
feature_cols = [c for c in feature_cols if raw[c].notna().any()]
OK = next((c for c in ("ok_frac", "scrape_ok_frac") if c in feature_cols), None)
LEAD = "is_leader" if "is_leader" in feature_cols else None
LVL = [c for c in feature_cols if any(t in c for t in ("rss", "goroutines", "_level"))]
raw["y"] = (raw.y_self_class != "Normal").astype(int)
active = raw[raw.m_period == "activeive"].reset_index(drop=True)
reliable = active[active[OK] >= 0.5].reset_index(drop=True) if OK else active
base_features = [c for c in feature_cols if c != OK]
print(f"features({len(feature_cols)}): {feature_cols}\nscrape-success col: {OK}  leader col: {LEAD}  level cols: {LVL}")
print(f"activeive windows={len(active)} positives={int(active.y.sum())} prevalence={active.y.mean():.3f} episodes={active.g_episode.nunique()}")


def fit(X, y): return make_pipeline(SimpleImputer(strategy="median", add_indicator=True), LDA()).fit(X, y)


def oof(d, fs, y):
    s, X, g = np.full(len(d), np.nan), d[fs].to_numpy(float), d.g_episode.to_numpy()
    for tr, te in GroupKFold(5).split(X, y, g):
        if 0 < y[tr].sum() < len(tr): s[te] = fit(X[tr], y[tr]).decision_function(X[te])
    return s


def rep(name, d, fs):
    y = d.y.to_numpy()
    if y.sum() < 20 or (1 - y).sum() < 20: print(f"  {name:<46} too few rows"); return
    s = oof(d, fs, y); k = ~np.isnan(s); a, p = auc(y[k], s[k]), aps(y[k], s[k])
    print(f"  {name:<46} n={k.sum():>6} pos={int(y[k].sum()):>4} prev={y[k].mean():.3f} AUC={a:.3f} AP={p:.3f} lift x{p / y[k].mean():.1f}")


print("\n[1] share of positives that are SILENT to the scraper (replica down/frozen. no local telemetry exists)")
if OK: print(active[active.y == 1].assign(silent=lambda x: x[OK] < 0.5).groupby("y_self_class").silent.mean().round(2).to_string())
print("\n[2] ablations (LDA, GroupKFold on episode)")
rep("A  baseline (as in your eval)", active, feature_cols)
rep("B  reporting replicas only, no ok_frac", reliable, base_features)
if LEAD:
    core_features = [c for c in base_features if c != LEAD]; lead = reliable[LEAD] >= 0.5
    rep("C  B without is_leader", reliable, core_features)
    rep("D  B, LEADER rows only (role fixed)", reliable[lead].reset_index(drop=True), core_features)
    rep("E  B, VALIDATOR rows only (role fixed)", reliable[~lead].reset_index(drop=True), core_features)
    if LVL: rep(f"F  C without level cols {LVL}", reliable, [c for c in core_features if c not in LVL])
    print("\n    leader-row share  negatives vs positives (role confound):")
    print(active.assign(leader=active[LEAD] >= 0.5).groupby("y").leader.mean().round(3).to_string())

print("\n[3] per-class AUC vs Normal, reporting replicas only, no ok_frac")
for c in FAULT_CLASSES:
    dd = reliable[reliable.y_self_class.isin([c, "Normal"])].reset_index(drop=True); y = (dd.y_self_class == c).astype(int).to_numpy()
    if y.sum() < 20: print(f"  {c:<26} <20 reporting positive windows (n={int(y.sum())}) -> not locally observable"); continue
    s = oof(dd, base_features, y); k = ~np.isnan(s)
    print(f"  {c:<26} AUC={auc(y[k], s[k]):.3f}  windows={int(y.sum())} episodes={dd[y == 1].g_episode.nunique()}")

print("\n[4] deployment check: threshold picked on TRAIN episodes only; evaluated on held-out episodes")
y, g, X = reliable.y.to_numpy(), reliable.g_episode.to_numpy(), reliable[base_features].to_numpy(float)
rest = raw[raw.m_period.isin(["pre", "post"])]; rest = rest[rest[OK] >= 0.5] if OK else rest
R = []
for tr, te in GroupKFold(5).split(X, y, g):
    m = fit(X[tr], y[tr]); st = m.decision_function(X[tr])
    ths = np.quantile(st, np.linspace(0.5, 0.999, 200))
    t = ths[int(np.argmax([2 * ((st >= t_) & (y[tr] == 1)).sum() / max(1, (st >= t_).sum() + y[tr].sum()) for t_ in ths]))]
    se = m.decision_function(X[te]) >= t; tp = (se & (y[te] == 1)).sum(); r = rest[rest.g_episode.isin(set(g[te]))]
    fa = [(m.decision_function(r[r.m_period == p][base_features].to_numpy(float)) >= t).mean() if (r.m_period == p).any() else np.nan for p in ("pre", "post")]
    R.append([tp / max(1, se.sum()), tp / max(1, y[te].sum()), *fa])
R = np.array(R)
for i, nm in enumerate(["precision (activeive)", "recall (activeive)", "false-alarm rate, PRE rows", "false-alarm rate, POST rows"]):
    print(f"  {nm:<30} {np.nanmean(R[:, i]):.3f} ± {np.nanstd(R[:, i]):.3f}")

print(f"\n[5] permutation null, same metric (AUC) and same task. the target replica is re-drawn inside each episode ({N_PERMUTATIONS} perms)")
s0 = oof(reliable, base_features, reliable.y.to_numpy()); k = ~np.isnan(s0); obs = auc(reliable.y.to_numpy()[k], s0[k])
rng, nulls = np.random.default_rng(0), []
idx = reliable.groupby("g_episode").indices; faulted = reliable.groupby("g_episode").y.max(); orr = reliable.g_orderer.to_numpy()
for _ in range(N_PERMUTATIONS):
    yp = np.zeros(len(reliable), int)
    for ep, ii in idx.items():
        if faulted[ep]: yp[ii] = (orr[ii] == rng.choice(np.unique(orr[ii]))).astype(int)
    sp = oof(reliable, base_features, yp); k = ~np.isnan(sp)
    if yp[k].sum() and (1 - yp[k]).sum(): nulls.append(auc(yp[k], sp[k]))
nulls = np.array(nulls)
print(f"  null AUC={nulls.mean():.3f}±{nulls.std():.3f}  observed={obs:.3f}  p={(1 + (nulls >= obs).sum()) / (len(nulls) + 1):.4f} (floor 1/{len(nulls) + 1})")
