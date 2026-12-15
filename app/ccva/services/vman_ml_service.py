"""
VMan MLM v1.0 CCVA prediction service.

Wraps the vman_ml package (CCVAPredictor + DataPreprocessor) so it fits
the same call pattern as runCCVA / InterVA5.  Returns a list of dicts
with an 'ID' key (== instance-ID from the ODK form) and cause-of-death
fields that are compatible with getVADataAndMergeWithResults.

vman_ml is installed as a pip package from https://github.com/vman-tool/ccva-ml.
To update the ML code, bump the tag in requirements.txt and rebuild the image.
To update the model, copy the new .pkl into ml_models/ and update model_registry.json.
"""

from __future__ import annotations

import contextlib
import json
import os
import platform
import sys
import threading
import time
import types
import logging
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

import pandas as pd
from app.shared.utils.async_utils import call_update_callback

logger = logging.getLogger(__name__)


def _ensure_vman_ml_resource_dictionaries() -> None:
    """Create lightweight fallback instrument dictionaries when packaged workbooks are absent."""
    try:
        import vman_ml.instrument_dictionary as instrument_dictionary  # type: ignore
    except Exception:
        return

    resource_dir = Path(instrument_dictionary.__file__).resolve().parent / "resources" / "dictionaries"
    resource_dir.mkdir(parents=True, exist_ok=True)

    # Derived from WORKBOOKS rather than a hardcoded tuple, so this stays in
    # sync automatically if instrument versions/countries are added or
    # renamed (a hardcoded ("2016", "2022") here is what let stale/mislabeled
    # workbooks go unnoticed previously).
    for version in instrument_dictionary.WORKBOOKS:
        json_path = resource_dir / f"va_instr_{version}.json"
        if json_path.exists():
            continue

        payload = {
            "version": version,
            "source_file": f"fallback://{version}",
            "settings": {},
            "survey": [],
            "survey_columns": [],
            "survey_index": {},
            "feature_columns": [],
            "choice_lists": {},
        }
        with json_path.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, ensure_ascii=False)


_ensure_vman_ml_resource_dictionaries()

# SHAP 0.49.x + sklearn 1.7+ segfaults on ARM64 (Apple Silicon) when
# TreeExplainer runs in multi-threaded C++ contexts.  SHAP is disabled below
# (_get_shap_explainer patched to None), so the crash can't occur.  We still
# constrain threads on ARM64 dev boxes as a belt-and-suspenders guard, but on
# Linux/AMD64 (production Docker) we leave threading unrestricted so the
# SentenceTransformer embedding model can use all available CPU cores.
if platform.machine() in ("arm64", "aarch64"):
    os.environ.setdefault("OMP_NUM_THREADS", "1")
    os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
    os.environ.setdefault("MKL_NUM_THREADS", "1")
    os.environ.setdefault("NUMEXPR_NUM_THREADS", "1")

from vman_ml.processing import DataPreprocessor
from vman_ml.prediction import CCVAPredictor
from vman_ml.instrument_dictionary import detect_instrument_version


def _register_ccva_ml_aliases() -> None:
    """Register ccva_ml.* aliases for model files pickled before the package rename.

    The current ccva_model_combined.pkl was saved when the package was still
    named 'ccva_ml'. joblib/pickle needs the original module paths to unpickle
    the classes. Once the model is retrained with the package named 'vman_ml',
    this function can be removed.
    """
    import importlib
    for sub in ("processing", "prediction", "narrative", "instrument_dictionary",
                "mapcauselist", "label_audit"):
        src = f"vman_ml.{sub}"
        dst = f"ccva_ml.{sub}"
        if dst not in sys.modules:
            try:
                mod = importlib.import_module(src)
                alias = types.ModuleType(dst)
                alias.__dict__.update(mod.__dict__)
                alias.__name__ = dst
                sys.modules[dst] = alias
            except ImportError:
                pass
    if "ccva_ml" not in sys.modules:
        import vman_ml as _vman_ml
        root = types.ModuleType("ccva_ml")
        root.__dict__.update(_vman_ml.__dict__)
        sys.modules["ccva_ml"] = root


_register_ccva_ml_aliases()

# Default model: backend/app/ccva/ml_models/ccva_model_combined.pkl
# Replace this file (and update model_registry.json) after each retrain.
_DEFAULT_MODEL = Path(__file__).parent.parent / "ml_models" / "ccva_model_combined.pkl"

# Process-level predictor cache.
# CCVAPredictor is expensive: unpickling XGBoost + initialising the
# SentenceTransformer model takes 10-30 s.  Caching at module level means
# each Celery worker process pays that cost once and reuses the predictor
# for every subsequent task — the embedding model stays warm in memory.
_predictor_cache: dict[str, "CCVAPredictor"] = {}
_predictor_lock = threading.Lock()


def _get_cached_predictor(model_path: Path) -> "CCVAPredictor":
    key = str(model_path)
    if key not in _predictor_cache:
        with _predictor_lock:
            if key not in _predictor_cache:
                p = CCVAPredictor(str(model_path), verbose=False)
                p._get_shap_explainer = lambda: None  # SHAP disabled (see above)
                _predictor_cache[key] = p
    return _predictor_cache[key]


def invalidate_predictor_cache(model_path: Path = _DEFAULT_MODEL) -> None:
    """Drops the cached predictor for model_path so the next call to
    _get_cached_predictor reloads it from disk - call this right after
    overwriting the file (settings_routes.py's upload/restore endpoints).

    Only clears *this process's* cache. Celery workers run as separate OS
    processes with their own independent copy of _predictor_cache (see the
    comment above it) - this does nothing for them. They need their own
    cache cleared or the worker process restarted to pick up a new model.
    """
    with _predictor_lock:
        _predictor_cache.pop(str(model_path), None)


# Guards the "mutate predictor thresholds -> predict -> restore" critical
# section below. _predictor_lock (above) only protects cache population -
# without this second lock, a bulk CCVA run (run_vman_ml) and a single-record
# PCVA ML analysis (ml_analysis_service.py) happening concurrently in the
# same worker process could interleave, since both call predict_detailed on
# the *same* cached CCVAPredictor instance and this is the only place either
# of them mutates its threshold attributes. This serializes all VMan ML
# predictions (bulk and individual) against each other; acceptable since
# predict_detailed is itself already thread-pool-parallelised internally and
# an individual prediction is a single record, not a bottleneck.
_prediction_lock = threading.Lock()


@contextlib.contextmanager
def predictor_thresholds(
    predictor: "CCVAPredictor",
    dk_threshold: Optional[float] = None,
    ood_threshold: Optional[float] = None,
):
    """Temporarily override predictor.dk_threshold / .ood_threshold for one
    predict_detailed call, then restore whatever the predictor had before -
    shared by both the bulk (run_vman_ml) and individual (PCVA ML analysis)
    prediction paths so they apply thresholds the same way instead of one of
    them silently defaulting to whatever state the shared predictor happens
    to be in.

    ood_threshold only ever *adds* a confidence-based OOD check alongside the
    model's own calibrated entropy threshold (see vman_ml's predict_detailed,
    which OR's an entropy_mask and confidence_mask together) - it no longer
    zeroes out predictor.ood_entropy_threshold to force entropy off, which is
    what silently discarded the model's better-calibrated check before.
    """
    with _prediction_lock:
        orig_dk = predictor.dk_threshold
        orig_ood = predictor.ood_threshold
        try:
            if dk_threshold is not None and 0 < dk_threshold <= 1:
                predictor.dk_threshold = dk_threshold
            if ood_threshold is not None and 0 < ood_threshold < 1:
                predictor.ood_threshold = ood_threshold
            yield
        finally:
            predictor.dk_threshold = orig_dk
            predictor.ood_threshold = orig_ood


# Human-readable display names for cluster and special prediction labels.
# Applied post-prediction — no retraining needed to change these.
_CAUSE_DISPLAY_NAMES: dict[str, str] = {
    # Cluster labels generated at training time by processing._who_cluster_label()
    "cluster_circulatory_system_disorders":                       "Circulatory System Disorders",
    "cluster_diseases_of_the_circulatory_system":                 "Circulatory System Diseases",
    "cluster_external_causes_of_death":                           "External Causes of Death",
    "cluster_gastrointestinal_disorders":                         "Gastrointestinal Disorders",
    "cluster_infectious_and_parasitic_diseases":                  "Infectious & Parasitic Diseases",
    "cluster_mental_and_nervous_system_disorders":                "Mental & Nervous System Disorders",
    "cluster_neonatal_causes_of_death":                           "Neonatal Causes of Death",
    "cluster_neoplasms":                                          "Neoplasms",
    "cluster_nutritional_and_endocrine_disorders":               "Nutritional & Endocrine Disorders",
    "cluster_pregnancy_childbirth_and_puerperium_related_disorders": "Pregnancy & Childbirth Disorders",
    "cluster_renal_disorders":                                    "Renal Disorders",
    "cluster_respiratory_disorders":                              "Respiratory Disorders",
    "cluster_stillbirths":                                        "Stillbirths",
    # Special / fallback labels
    "out_of_distribution":                                        "Undetermined",
}


def _display_cause(label: str | None) -> str:
    """Return a human-readable display name for a prediction label."""
    if not label:
        return ""
    return _CAUSE_DISPLAY_NAMES.get(label, label)


def run_vman_ml(
    odk_raw: pd.DataFrame,
    file_id: str,
    id_col: Optional[str],
    update_callback: Optional[Callable] = None,
    dk_threshold: Optional[float] = None,
    ood_threshold: Optional[float] = None,
    model_path: Optional[str] = None,
    start_time: Optional[datetime] = None,
) -> list[dict]:
    """
    Run VMan MLM v1.0 prediction on *odk_raw* and return a list of result dicts
    whose 'ID' field contains the VA instance-ID value from *id_col*.

    Each dict includes:
      ID, CAUSE1, LIK1, CAUSE2, LIK2,
      pred_probability, pred_confidence_lower, pred_confidence_upper,
      pred_entropy, pred_notes, algorithm, task_id
    """
    if start_time is None:
        start_time = datetime.now()
    n_records = len(odk_raw)

    def _elapsed() -> str:
        s = (datetime.now() - start_time).seconds
        return f"{s // 3600}:{(s // 60) % 60:02d}:{s % 60:02d}"

    def _progress(pct: int, msg: str, log: Optional[str] = None) -> None:
        if update_callback:
            payload = {
                "progress": pct,
                "message": msg,
                "status": "running",
                "task_id": file_id,
                "elapsed_time": _elapsed(),
                "error": False,
                "total_records": n_records,
            }
            if log:
                payload["log"] = log
            call_update_callback(update_callback, payload)

    # ── 1. Validate model path ────────────────────────────────────────────────
    resolved_model = Path(model_path) if model_path else _DEFAULT_MODEL
    if not resolved_model.exists():
        raise FileNotFoundError(f"VMan ML model not found: {resolved_model}")

    # ── 2. Preprocess ─────────────────────────────────────────────────────────
    _progress(10, f"Formatting & cleaning {n_records:,} records...",
              log=f"VMan MLM v1.0 | preprocessing {n_records} VA records")
    t_preprocess = time.perf_counter()

    preprocessor = DataPreprocessor(verbose=False)

    def _preprocess_progress(pct: int) -> None:
        # Map 0-100 from change_null_toskipped → overall 10-20%
        _progress(10 + int(pct * 0.10), f"Cleaning & preparing records... ({pct}%)")

    df = preprocessor._preprocess_data(odk_raw.copy(), progress_callback=_preprocess_progress)
    t_preprocess = time.perf_counter() - t_preprocess

    # ── 3. Detect instrument version ──────────────────────────────────────────
    t_detect = time.perf_counter()
    detection = detect_instrument_version(df)
    version = detection.get("version", "unknown") if isinstance(detection, dict) else "unknown"
    t_detect = time.perf_counter() - t_detect
    _progress(22, "Validating instrument structure...",
              log=(f"VMan MLM v1.0 | preprocess: {t_preprocess:.1f}s | "
                   f"instrument version detected: {version} ({t_detect:.2f}s)"))

    # ── 4. Load model (from cache when available) ─────────────────────────────
    t_load = time.perf_counter()
    is_cached = str(resolved_model) in _predictor_cache
    _progress(30, "Loading prediction model...",
              log=f"VMan MLM v1.0 | {'reusing cached' if is_cached else 'loading'} model from {resolved_model.name}")
    predictor = _get_cached_predictor(resolved_model)
    t_load = time.perf_counter() - t_load

    model_name = type(predictor.model).__name__
    n_classes = len(predictor.original_classes)
    n_features = len(predictor.expected_columns)
    _progress(35, "Configuring prediction model...",
              log=(f"VMan MLM v1.0 | model {'(cached)' if is_cached else f'loaded in {t_load:.1f}s'} | "
                   f"{model_name} | {n_features} features | {n_classes} cause classes | "
                   f"DK threshold: {predictor.dk_threshold:.0%} | "
                   f"OOD entropy > {predictor.ood_entropy_threshold:.3f}"))

    # ── 5. Apply threshold overrides ─────────────────────────────────────────
    # Actual override + restore happens in predictor_thresholds() around the
    # predict_detailed call below - this just logs what's about to change.
    if ood_threshold is not None and 0 < ood_threshold < 1:
        _progress(36, "Applying classification thresholds...",
                  log=(f"VMan MLM v1.0 | OOD confidence threshold overridden to {ood_threshold} "
                       f"(added alongside, not instead of, the model's own entropy threshold)"))

    if dk_threshold is not None and 0 < dk_threshold <= 1:
        _progress(37, "Applying classification thresholds...",
                  log=f"VMan MLM v1.0 | DK threshold overridden to {dk_threshold:.0%}")

    # ── 6. Predict — native progress callback + parallel predict_proba ──────────
    # predict_detailed now accepts a progress_callback.  The callback receives
    # a 0-100 value from inside predict_detailed; we remap that into the
    # 40-80% band of our overall task progress bar.
    #
    # Internally, predict_detailed splits the scaled numpy array into chunks and
    # runs model.predict_proba on them in a ThreadPoolExecutor, so multiple CPU
    # cores are used even though we make a single call here.
    #
    # A heartbeat thread fires every 5 s and gently advances the progress bar
    # when predict_detailed hasn't emitted a callback recently, so the UI never
    # appears stuck.  The nudge is capped at 79% to avoid overshooting the band.
    t_predict = time.perf_counter()
    _heartbeat_stop = threading.Event()
    _last_cb_time: list[float] = [time.monotonic()]
    _last_reported_pct: list[int] = [40]

    def _native_predict_cb(inner_pct: int, msg: str = "") -> None:
        """Map predict_detailed's 0-100 → our 40-80% band and forward to UI."""
        _last_cb_time[0] = time.monotonic()
        outer_pct = 40 + int(inner_pct * 0.40)   # 0%→40%  100%→80%
        _last_reported_pct[0] = outer_pct
        _progress(outer_pct,
                  f"Making predictions... ({inner_pct}%)" if not msg else f"Predicting: {msg}",
                  log=f"VMan MLM v1.0 | predict_detailed ({inner_pct}%) — {msg}")

    def _heartbeat() -> None:
        """Every 5 s: if no callback has arrived, nudge the bar by 1% (max 79%)."""
        while not _heartbeat_stop.wait(5):
            silence = time.monotonic() - _last_cb_time[0]
            if silence >= 4:
                nudged = min(79, _last_reported_pct[0] + 1)
                _last_reported_pct[0] = nudged
                _progress(nudged,
                          f"Making predictions... ",
                          log=f"VMan MLM v1.0 | predict_detailed running | "
                              f"no callback for {silence:.0f}s | elapsed {_elapsed()}")

    _hb = threading.Thread(target=_heartbeat, daemon=True)
    _hb.start()

    # Auto-detect parallelism: use half the available CPUs, capped at 4 workers.
    # On unknown server hardware this respects the actual core count without
    # over-subscribing (each worker inherits its fair share of model threads).
    import os as _os
    n_cpus = _os.cpu_count() or 4
    n_workers = max(1, min(4, n_cpus // 2))

    _progress(40, f"Making CoD predictions for {n_records:,} records "
              f"({n_workers} workers)...",
              log=f"VMan MLM v1.0 | predict start | {n_records} records | "
                  f"{n_workers} workers | {n_cpus} CPUs")

    try:
        with predictor_thresholds(predictor, dk_threshold, ood_threshold):
            pred_df = predictor.predict_detailed(
                df,
                progress_callback=_native_predict_cb,
                n_parallel_workers=n_workers,
            )
    finally:
        _heartbeat_stop.set()
        _hb.join(timeout=1)

    t_predict = time.perf_counter() - t_predict
    throughput = n_records / t_predict if t_predict > 0 else 0
    _progress(80, "Compiling CoD results...",
              log=f"VMan MLM v1.0 | predict done | {t_predict:.1f}s | "
                  f"{throughput:.0f} records/s | {n_workers} parallel workers")

    # ── 7. Log OOD / DK / classified counts ──────────────────────────────────
    n_ood = int((pred_df["prediction"] == "out_of_distribution").sum())
    n_classified = int((pred_df["prediction"] != "out_of_distribution").sum())
    _progress(82, "Mapping CoD codes...",
              log=(f"VMan MLM v1.0 | {n_classified} classified | "
                   f"{n_ood} out-of-distribution | {n_records} total | "
                   f"predict wall-clock {t_predict:.1f}s ({throughput:.0f} rec/s)"))

    # ── 8. Map to InterVA5-compatible result dicts ────────────────────────────
    id_field = id_col or "instanceid"
    if id_field not in odk_raw.columns:
        id_series = pd.Series(odk_raw.index.astype(str), index=odk_raw.index, name=id_field)
    else:
        id_series = odk_raw[id_field].reindex(pred_df.index)

    records = []
    for idx, row in pred_df.iterrows():
        va_id = id_series.get(idx, str(idx))
        pred = row.get("prediction", "Undetermined")
        prob = float(row.get("pred_probability", 0.0)) if pd.notna(row.get("pred_probability")) else 0.0

        records.append({
            "ID":                      va_id,
            "CAUSE1":                  _display_cause(pred),
            "LIK1":                    round(prob * 100, 2),
            "CAUSE2":                  _display_cause(row.get("pred_second_prediction") or ""),
            "LIK2":                    None,
            "pred_probability":        prob,
            "pred_confidence_lower":   row.get("pred_confidence_lower"),
            "pred_confidence_upper":   row.get("pred_confidence_upper"),
            "pred_entropy":            row.get("pred_entropy"),
            "pred_notes":              row.get("pred_notes", ""),
            # Diagnostic fields: which OOD signal(s) fired (if any) and the
            # exact thresholds this model version compared against, so a
            # stored "Undetermined" can be explained later without a live
            # re-run against the (possibly since-replaced) model.
            "ood_reason":              row.get("ood_reason") or "",
            "ood_entropy_threshold_used":    row.get("ood_entropy_threshold_used"),
            "ood_confidence_threshold_used": row.get("ood_confidence_threshold_used"),
            "dk_threshold_used":              row.get("dk_threshold_used"),
            "cluster_confidence_threshold_used": row.get("cluster_confidence_threshold_used"),
            "algorithm":               "VManML10",
            "task_id":                 file_id,
        })

    logger.info(f"VMan ML produced {len(records)} predictions for task {file_id}")
    _progress(90, f"Finalizing {len(records):,} predictions...",
              log=(f"VMan MLM v1.0 | pipeline complete | "
                   f"{len(records)} predictions | elapsed {_elapsed()}"))
    return records
