#!/usr/bin/env python3
"""危害模型留出校准 + 回放对比的一键评估，输出可提交的 JSON 与 Markdown。

用法::

    python3 harness/hazard_eval.py \
        --fixture tests/fixtures/hazard_synthetic_20261203.jsonl \
        --out tests/fixtures/hazard-eval-20261203.json --seeds 30

口径
----
* 时间切分：最后 48h 为留出集，之前 5d 为训练集；
* 双窗：训练集内最后 24h 为主窗，其余为 7d 先验窗；
* 校准：landmark=0（新租约）与 landmark=300s（已活 5m），
  horizon ∈ {5m,15m,60m}；删失在 landmark+horizon 之前者排除；
* 回放：用真实 ``rotation.pick_account`` 排序 vs ``p_survive(15m)`` 反转，
  30 个种子，24h horizon。
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import hazard as hz  # noqa: E402
import hazard_replay as replay  # noqa: E402
import hazard_synth as synth  # noqa: E402

NOW = 1_796_000_000.0
HOLDOUT_S = 2 * 86400.0
HORIZONS = (300, 900, 3600)
FALLBACK_MEAN_S = 5215.6  # harness/rotation.py: FALLBACK_MEAN_LIFETIME_S


def _constant_brier(
    test: Sequence[hz.LeaseObservation],
    model: hz.HazardModel,
    horizon_s: int,
    landmark_s: float,
) -> dict[str, float]:
    pairs = hz._calibration_pairs(list(test), model, horizon_s, landmark_s)
    if not pairs:
        return {"brier": 0.0, "pred": 0.0}
    pred = math.exp(-float(horizon_s) / FALLBACK_MEAN_S)
    brier = sum((pred - y) ** 2 for _, y in pairs) / len(pairs)
    return {"brier": brier, "pred": pred, "n": len(pairs)}


def evaluate(
    observations: Sequence[hz.LeaseObservation],
    *,
    now: float,
    seeds: int,
    frailty: dict[str, float] | None = None,
) -> dict[str, Any]:
    cutoff = float(now) - HOLDOUT_S
    train = [r for r in observations if r.started_at < cutoff]
    test = [r for r in observations if r.started_at >= cutoff]
    main, prior = hz.split_windows(train, now=cutoff)
    model = hz.fit_model(main, prior)
    frailty = frailty or synth.true_frailty(9, seed=20261203)

    calibration: list[dict[str, Any]] = []
    for landmark in (0.0, 300.0):
        for result in hz.calibrate(test, model, horizons=HORIZONS, landmark_s=landmark):
            row = result.as_dict()
            row["landmark_s"] = landmark
            row["constant_fallback"] = _constant_brier(
                test, model, result.horizon_s, landmark
            )
            calibration.append(row)

    matrix = replay.run_matrix(
        seeds=range(1, int(seeds) + 1),
        estimator=model,
        frailty=frailty,
        true_params=synth.calibrated_params(),
    )

    prediction = model.predict((0.0, 0.55, 3.0, 12.0), horizons=HORIZONS)
    return {
        "generated_at": "2026-12-03",
        "synthetic": True,
        "provenance": {
            "real_rotation_log_readable": False,
            "real_executor_events_readable": False,
            "fixture": "tests/fixtures/hazard_synthetic_20261203.jsonl",
            "measured_uptimes_s": list(synth.MEASURED_UPTIMES_S),
            "measured_mean_s": synth.MEASURED_MEAN_S,
            "note": (
                "生产 rotation.jsonl 在本机不可读；用 L5R3 5 条死亡样本标定均值，"
                "形状/β/脆弱性为明示假设。所有数字仅用于方法验证，不代表线上。"
            ),
        },
        "split": {
            "now": now,
            "cutoff": cutoff,
            "train": len(train),
            "test": len(test),
            "main_window": len(main),
            "prior_window": len(prior),
            "main_events": sum(1 for r in main if r.event),
            "prior_events": sum(1 for r in prior if r.event),
        },
        "model": {
            "params": model.params.to_dict(),
            "h0_per_hour": [round(x * 3600.0, 4) for x in model.params.h0],
            "betas": [round(x, 6) for x in model.params.betas],
            "blend_weight": round(model.blend_weight, 4),
            "frailty_strength": model.frailty_strength,
            "frailty": {k: round(v, 4) for k, v in sorted(model.frailty.items())},
            "main_fit": model.main_fit.as_dict(),
            "prior_fit": model.prior_fit.as_dict() if model.prior_fit else None,
        },
        "reference_prediction": prediction.as_dict()
        | {"horizons": list(HORIZONS)},
        "calibration": calibration,
        "replay": {
            "config": matrix["config"],
            "aggregate": matrix["aggregate"],
            "runs": matrix["runs"],
        },
    }


def _md_table(calibration: Sequence[dict[str, Any]]) -> list[str]:
    lines = [
        "| landmark | horizon | n | 死亡数 | 基准存活率 | Brier | 基准 Brier | skill | "
        "ECE | 常数 fallback Brier |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for row in calibration:
        lines.append(
            f"| {int(row['landmark_s'])}s | {row['horizon_s'] // 60}m | {row['n']} | "
            f"{row['n_events']} | {row['base_rate']:.3f} | {row['brier']:.4f} | "
            f"{row['brier_base']:.4f} | {row['brier_skill']:+.4f} | "
            f"{row['ece']:.4f} | {row['constant_fallback']['brier']:.4f} |"
        )
    return lines


def _md_replay(aggregate: dict[str, dict[str, float]]) -> list[str]:
    lines = [
        "| 策略 | 启动 | Init 失败率 | 有用会话 h/启动 | 有用 h/READY | "
        "starts 燃烧 | hours 燃烧 | 丢失会话 h | 放弃会话 |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for key in replay.POLICIES:
        row = aggregate[key]
        lines.append(
            f"| {replay.POLICY_LABELS[key]} | {row['starts']:.1f} | "
            f"{row['init_fail_rate']:.3f} | {row['useful_hours_per_start']:.3f} | "
            f"{row['useful_hours_per_ready_start']:.3f} | {row['starts_burn']:.3f} | "
            f"{row['hours_burn']:.3f} | {row['lost_session_hours']:.2f} | "
            f"{row['abandoned_sessions']:.1f} |"
        )
    return lines


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--fixture",
        default="tests/fixtures/hazard_synthetic_20261203.jsonl",
    )
    parser.add_argument("--out", default="tests/fixtures/hazard-eval-20261203.json")
    parser.add_argument("--seeds", type=int, default=30)
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args(argv)
    observations = hz.load_observations(args.fixture)
    data = evaluate(observations, now=NOW, seeds=args.seeds)
    if args.out:
        target = Path(args.out)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(
            json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
    if not args.quiet:
        print("## 留出校准\n")
        print("\n".join(_md_table(data["calibration"])))
        print("\n## 回放（30 seeds 平均）\n")
        print("\n".join(_md_replay(data["replay"]["aggregate"])))
        print("\n## 参考预测\n")
        print(json.dumps(data["reference_prediction"], ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())