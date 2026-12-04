#!/usr/bin/env python3
# Massyl Benarab

import json
import numpy as np
import pandas as pd
from collections import Counter, defaultdict
from pathlib import Path
from sklearn.discriminant_analysis import LinearDiscriminantAnalysis, QuadraticDiscriminantAnalysis
from sklearn.model_selection import GroupKFold
from sklearn.preprocessing import StandardScaler, LabelEncoder
from sklearn.decomposition import PCA
from sklearn.metrics import (
    classification_report, confusion_matrix, f1_score,
    precision_recall_fscore_support, accuracy_score
)
from sklearn.impute import SimpleImputer
import warnings
warnings.filterwarnings("ignore")

SEED = 42
N_SPLITS = 5
DATA = Path(__file__).resolve().parent.parent / "datasets" / "network_shared_telemetry.csv.gz"
OUT_DIR = Path(__file__).resolve().parent.parent / "results"
OUT_DIR.mkdir(parents=True, exist_ok=True)

def load_dataset(path):
    rows = []
    with open(path) as f:
        for line in f:
            rows.append(json.loads(line))
    df = pd.DataFrame(rows)
    return df

def prepare_features(df):
    all_f = [c for c in df.columns if c.startswith("F_")]
    clean = {}
    for c in all_f:
        norm = c.replace("example.com.", "")
        if "example.com." in c:
            if norm not in clean:
                clean[norm] = c
        else:
            clean[norm] = c
    feat_cols = sorted(clean.values())
    
    X = df[feat_cols].astype(float)
    null_frac = X.isnull().mean()
    keep = null_frac[null_frac <= 0.60].index.tolist()
    X = X[keep]
    feat_cols = keep
    
    y = df["y_S"].values
    groups = df["episode_id"].values
    
    imp = SimpleImputer(strategy="median")
    X_imp = imp.fit_transform(X)
    
    print(f"  After clean+null-filter: {len(feat_cols)} features retained")
    return X_imp, y, groups, feat_cols

def run_cv(X, y, groups, model_factory, name, n_pca=None):
    gkf = GroupKFold(n_splits=N_SPLITS)
    le = LabelEncoder()
    y_enc = le.fit_transform(y)
    classes = le.classes_
    
    all_true = []
    all_pred = []
    fold_reports = []
    
    for fold, (train_idx, test_idx) in enumerate(gkf.split(X, y_enc, groups)):
        X_tr, X_te = X[train_idx], X[test_idx]
        y_tr, y_te = y_enc[train_idx], y_enc[test_idx]
        
        scaler = StandardScaler()
        X_tr_s = scaler.fit_transform(X_tr)
        X_te_s = scaler.transform(X_te)
        
        if n_pca is not None:
            pca = PCA(n_components=min(n_pca, X_tr_s.shape[0]-1, X_tr_s.shape[1]), random_state=SEED)
            X_tr_s = pca.fit_transform(X_tr_s)
            X_te_s = pca.transform(X_te_s)
        
        clf = model_factory()
        try:
            clf.fit(X_tr_s, y_tr)
            pred = clf.predict(X_te_s)
        except Exception as e:
            print(f"  [{name}] fold {fold} FAILED: {e}")
            maj = np.bincount(y_tr).argmax()
            pred = np.full_like(y_te, maj)
        
        all_true.extend(y_te)
        all_pred.extend(pred)
        
        f1 = f1_score(y_te, pred, average="macro", zero_division=0)
        fold_reports.append({"fold": fold, "macro_f1": float(f1), "n_test": len(test_idx)})
        print(f"  [{name}] fold {fold}: macro-F1={f1:.3f}  n_test={len(test_idx)}")
    
    report = classification_report(
        all_true, all_pred, target_names=classes, zero_division=0, output_dict=True
    )
    cm = confusion_matrix(all_true, all_pred)
    macro_f1 = f1_score(all_true, all_pred, average="macro", zero_division=0)
    weighted_f1 = f1_score(all_true, all_pred, average="weighted", zero_division=0)
    acc = accuracy_score(all_true, all_pred)
    
    return {
        "model": name,
        "macro_f1": float(macro_f1),
        "weighted_f1": float(weighted_f1),
        "accuracy": float(acc),
        "fold_reports": fold_reports,
        "classification_report": report,
        "confusion_matrix": cm.tolist(),
        "classes": list(classes),
        "n_samples": len(y),
        "n_groups": len(set(groups)),
    }

def main():
    print("=" * 60)
    print("POP-CLASSIFIER-001  LDA + QDA  |  GroupKFold(episode_id)")
    print("=" * 60)
    
    df = load_data(DATA)
    print(f"Loaded {len(df)} rows, {df['episode_id'].nunique()} episodes")
    print("Label distribution:", dict(Counter(df["y_S"])))
    
    X, y, groups, feat_cols = prepare_xy(df)
    print(f"Features: {len(feat_cols)}  |  Groups unique: {len(set(groups))}")
    
    print("\n--- Linear Discriminant Analysis (LDA, shrinkage=auto) ---")
    lda_res = run_cv(
        X, y, groups,
        lambda: LinearDiscriminantAnalysis(solver="lsqr", shrinkage="auto"),
        "LDA"
    )
    
    print("\n--- Quadratic Discriminant Analysis (QDA, reg=0.3, PCA=20) ---")
    qda_res = run_cv(
        X, y, groups,
        lambda: QuadraticDiscriminantAnalysis(reg_param=0.3, store_covariance=False),
        "QDA",
        n_pca=20
    )
    
    summary = {
        "batch_id": "POP-CLASSIFIER-001",
        "timestamp": "20261002T100000Z",
        "data": str(DATA),
        "n_rows": len(df),
        "n_episodes": int(df["episode_id"].nunique()),
        "n_features": len(feat_cols),
        "cv": f"GroupKFold n_splits={N_SPLITS} on episode_id",
        "lda": {
            "macro_f1": lda_res["macro_f1"],
            "weighted_f1": lda_res["weighted_f1"],
            "accuracy": lda_res["accuracy"],
        },
        "qda": {
            "macro_f1": qda_res["macro_f1"],
            "weighted_f1": qda_res["weighted_f1"],
            "accuracy": qda_res["accuracy"],
        },
        "label_counts": dict(Counter(df["y_S"])),
        "note": "EQU/INCORRECT still sparse (5 rows each); TIM-CPU blocked; Coalition present",
    }
    
    out_json = OUT_DIR / "POP_CLASSIFIER_001_summary.json"
    with open(out_json, "w") as f:
        json.dump(summary, f, indent=2)
    
    with open(OUT_DIR / "POP_CLASSIFIER_001_LDA_full.json", "w") as f:
        json.dump(lda_res, f, indent=2)
    with open(OUT_DIR / "POP_CLASSIFIER_001_QDA_full.json", "w") as f:
        json.dump(qda_res, f, indent=2)
    
    print("\n" + "=" * 60)
    print("RESULTS SUMMARY")
    print("=" * 60)
    print(f"LDA  macro-F1: {lda_res['macro_f1']:.4f}  weighted-F1: {lda_res['weighted_f1']:.4f}  acc: {lda_res['accuracy']:.4f}")
    print(f"QDA  macro-F1: {qda_res['macro_f1']:.4f}  weighted-F1: {qda_res['weighted_f1']:.4f}  acc: {qda_res['accuracy']:.4f}")
    print(f"\nSaved: {out_json}")
    print("PHASE4 first classifier batch complete.")
    
    return summary

if __name__ == "__main__":
    main()
