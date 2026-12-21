#!/usr/bin/env python3
"""Kaggle 槽位 backend 名 / 端口派生：把 slot>4 的槽位也变成可注册的后端。

背景（2026-12-14 现场）：``harness/relay-backends/`` 只声明了
``kaggle-balsercamps``（slot0 → 19018）与 ``-2..-5``（slot1..4 → 19020..19023）
共 5 份端口。临时把账号 ``max_concurrent`` 抬到 10 后，``_ensure_pool`` 按要求
推了 slot5-9，租约 backend 名是 ``kaggle-balsercamps-6..10``——模板里没有这些
名字，也没有端口：relay group 的后端白名单直接由策略目录推导
（``bridge`` 侧 ``policyBackendsFor(policy_dir, …)`` → ``relay.SyncBackends``），
名字不在策略目录里时握手一律 ``REGISTER reject name=… not in backend list``，
即“claim 得到租约但永远注册不上、调度面看不见”。

取舍：动态扩展 vs 复用端口映射
--------------------------------
本模块选 **动态扩展**（按槽号确定性派生名字与端口），理由：

* ``max_concurrent`` 是可配置的（现场就是从 5 抬到 10 再改回 5），静态模板只能
  覆盖写死的那几档，下一次调参又要加文件；派生公式对任意槽号都成立。
* 端口必须**确定性**且跨重启不变（否则重启后同一槽换端口，relay 侧注册名/端口
  对不上，健康探针与调度都会漂），所以动态扩展的输入只有“槽号 + 模板端口”，
  不引入随机或首次适配顺序依赖。
* “复用端口映射”方案（多个槽共用一个 backend 名/端口）会退化成 relay 的同名
  后到顶替（``REGISTER-REPLACED``）：5 个槽轮番顶掉彼此，只有一个 agent 在
  线，其余槽持续空载拒连——这正是既有 ``_register_name_for`` 逐槽唯一名的原因，
  不能为 slot>4 破例。

派生规则（``slot_ports``）：

* slot0..4 → 直接取 ``harness/relay-backends/kaggle-*.json`` 模板端口（唯一来源，
  不在本模块硬编码 19020..19023）。
* slot>=5 → 从模板里出现过的最大端口之后顺延（现为 19023 → 19024 起），
  跳过任何已被占用的端口（模板端口、显式 ``reserved``），按槽号升序确定分配。

本模块只做“名字/端口/策略文档”的纯派生，不碰线上配置：写盘入口
``ensure_policies()`` 必须由调用方显式 ``apply=True`` 才落盘，并只在给定
``policy_dir`` 里新增/更新 ``<backend>.json``。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Iterable

HARNESS_DIR = Path(__file__).resolve().parent
if str(HARNESS_DIR) not in sys.path:
    sys.path.insert(0, str(HARNESS_DIR))

import relay_policy  # noqa: E402

#: 仓库模板覆盖的槽数（slot0..4）。slot>=该值没有模板，需要动态扩展。
TEMPLATED_SLOTS = 5
#: 动态扩展从哪个槽号开始（= 模板覆盖的槽数）。
DYNAMIC_SLOT_START = TEMPLATED_SLOTS
#: 模板里没见过的 kaggle 后端时，动态扩展的端口起点（= 现网 19023 之后的第一个）。
DYNAMIC_PORT_START = 19024
#: 派生的槽数上限：``max_concurrent`` 写错（0/巨大值）时不做无限扩展。
MAX_SLOTS = 32
#: kaggle 模板的 relay 注册端口（策略文档里 listen.relay 的默认值）。
KAGGLE_RELAY_PORT = 18882
#: 仓库模板目录（``harness/relay-backends``）。
RELAY_BACKENDS_DIR = HARNESS_DIR / "relay-backends"
#: 策略文件权限：与 relay_policy 一致（只允许属主读）。
POLICY_MODE = relay_policy.POLICY_MODE


def backend_name(slug: str, slot: int = 0) -> str:
    """slot → backend 名（逐字镜像 ``kaggle_lease.backend_name``，由测试锁住同构）。"""
    return f"kaggle-{slug}" if slot <= 0 else f"kaggle-{slug}-{slot + 1}"


def slot_of_backend_name(name: str, slug: str = "balsercamps") -> int | None:
    """backend 名 → 槽号；不是该账号的 kaggle 后端名时返回 ``None``。"""
    raw = str(name or "").strip()
    base = f"kaggle-{slug}"
    if raw == base:
        return 0
    if not raw.startswith(base + "-"):
        return None
    tail = raw[len(base) + 1 :]
    if not tail.isdigit():
        return None
    slot = int(tail) - 1
    return slot if slot > 0 else None


def _as_port(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        return 0
    try:
        port = int(value)
    except (TypeError, ValueError):
        return 0
    return port if 0 < port < 65536 else 0


def _read_json(path: Path) -> Any:
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def template_docs(directory: str | Path | None = None) -> dict[str, dict[str, Any]]:
    """``backend 名 → 策略模板文档``（只读 ``relay-backends/*.json``）。"""
    base = Path(directory).expanduser() if directory else RELAY_BACKENDS_DIR
    out: dict[str, dict[str, Any]] = {}
    try:
        files = sorted(base.glob("*.json"))
    except OSError:
        return out
    for path in files:
        doc = _read_json(path)
        if not isinstance(doc, dict):
            continue
        name = str(doc.get("name") or "").strip() or path.stem
        out[name] = doc
    return out


def template_ports(directory: str | Path | None = None) -> dict[str, int]:
    """``backend 名 → listen.backend 端口``（模板是端口分配的唯一起点）。"""
    ports: dict[str, int] = {}
    for name, doc in template_docs(directory).items():
        listen = doc.get("listen") if isinstance(doc.get("listen"), dict) else {}
        port = listen.get("backend")
        if isinstance(port, int) and not isinstance(port, bool) and port > 0:
            ports[name] = int(port)
    return ports


def _kaggle_slugs(docs: dict[str, dict[str, Any]]) -> list[str]:
    out: list[str] = []
    for name, doc in sorted(docs.items()):
        if str(doc.get("kind") or "kaggle") != "kaggle":
            continue
        if not name.startswith("kaggle-"):
            continue
        slug = name[len("kaggle-") :]
        # 去掉尾部槽位号：kaggle-<slug>-<N>
        head, _, tail = slug.rpartition("-")
        slug = head if head and tail.isdigit() else slug
        if slug and slug not in out:
            out.append(slug)
    return out


def slot_ports(
    slug: str = "balsercamps",
    max_slots: int = MAX_SLOTS,
    *,
    directory: str | Path | None = None,
    reserved: Iterable[int] = (),
) -> dict[int, dict[str, Any]]:
    """``槽号 → {name, port, source}``（slot0..max_slots-1；slot>=5 动态扩展）。"""
    docs = template_docs(directory)
    ports = template_ports(directory)
    taken = {int(p) for p in ports.values()}
    taken.update(int(p) for p in reserved if isinstance(p, int) and not isinstance(p, bool))
    limit = max(1, min(MAX_SLOTS, int(max_slots)))
    next_port = max([DYNAMIC_PORT_START, *[p + 1 for p in taken if p >= DYNAMIC_PORT_START]])
    out: dict[int, dict[str, Any]] = {}
    for slot in range(limit):
        name = backend_name(slug, slot)
        port = ports.get(name)
        if isinstance(port, int) and port > 0:
            out[slot] = {"name": name, "port": int(port), "source": "template"}
            continue
        while next_port in taken:
            next_port += 1
        taken.add(next_port)
        out[slot] = {"name": name, "port": next_port, "source": "dynamic"}
        next_port += 1
    return out


def dynamic_ports(
    *,
    slug: str = "",
    directory: str | Path | None = None,
) -> dict[str, int]:
    """所有 slot>=5 的 ``backend 名 → 端口``（供健康探针/端口解析兜底）。

    ``slug`` 为空时对模板里出现的每个 kaggle 账号都派生一遍，只返回没有模板
    覆盖的名字（slot>=``TEMPLATED_SLOTS``）。
    """
    docs = template_docs(directory)
    slugs = [slug] if slug else _kaggle_slugs(docs)
    out: dict[str, int] = {}
    reserved: set[int] = set()
    for one in slugs:
        # 跨账号也共享一份已分配端口集合：每个 slug 各自从 19024 重新起算
        # 会让两个账号的 slot>=5 撞到同一端口。
        for slot, info in slot_ports(
            one, MAX_SLOTS, directory=directory, reserved=reserved
        ).items():
            if info["source"] == "dynamic":
                out[info["name"]] = int(info["port"])
                reserved.add(int(info["port"]))
    return out


def merged_health_ports(directory: str | Path | None = None) -> dict[str, int]:
    """模板端口 + slot>=5 动态端口（健康探针/端口解析的唯一入口）。"""
    ports = template_ports(directory)
    ports.update(dynamic_ports(directory=directory))
    return ports


def policy_doc(
    name: str,
    port: int,
    *,
    directory: str | Path | None = None,
    base: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """派生一份可注册的 relay 策略文档（name/listen.backend 唯一确定）。"""
    docs = template_docs(directory)
    template = None
    slot = slot_of_backend_name(name)
    if slot is not None:
        # 同账号 slot0 的模板是同族最完整的基线（token_file/lease_file/kind/relay）。
        family = name[len("kaggle-") :].rpartition("-")[0]
        template = docs.get(f"kaggle-{family}") if family else None
    if template is None:
        for candidate in docs.values():
            if str(candidate.get("kind") or "kaggle") == "kaggle":
                template = candidate
                break
    doc = relay_policy.build_policy(
        name,
        int(port),
        base=base if isinstance(base, dict) and base else None,
        template=dict(template) if isinstance(template, dict) else None,
    )
    listen = doc.get("listen") if isinstance(doc.get("listen"), dict) else {}
    if str(doc.get("kind") or "") == "kaggle" and not _as_port(listen.get("relay")):
        # 模板没写 relay 时不能落到 build_policy 的 colab 默认 18881：kaggle 后端
        # 属 kaggle relay 组（独立端口），错组注册会直接被 relay 拒。
        doc["listen"] = {**listen, "relay": KAGGLE_RELAY_PORT}
    return doc


def _atomic_write_json(path: Path, doc: dict[str, Any]) -> None:
    relay_policy._atomic_write_json(path, doc)  # noqa: SLF001 — 同一套原子写法


def ensure_policies(
    policy_dir: str | Path,
    *,
    slug: str = "balsercamps",
    max_slots: int = MAX_SLOTS,
    live_slots: Iterable[int] | None = None,
    retire: Iterable[str] = (),
    directory: str | Path | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """把 slot>4 的策略文档落到 ``policy_dir``（relay group 白名单的来源）。

    ``live_slots`` 给定时只为这些槽位落盘（“claim 后立刻可注册”）；``retire``
    里的 backend 名会被**删除**策略文件（退休后释放端口/白名单名额；只对确认
    没有 live 租约的名字调用）。默认 ``dry_run=False`` 但需要显式传入
    ``policy_dir``——本模块不会被任何常驻进程自动调用。

    返回 ``{"created": [...], "updated": [...], "unchanged": [...],
    "released": [...], "ports": {...}, "conflicts": [...]}``。
    """
    target_dir = Path(policy_dir).expanduser()
    plan = slot_ports(slug, max_slots, directory=directory)
    slots = list(range(TEMPLATED_SLOTS, max_slots))
    if live_slots is not None:
        wanted = {int(s) for s in live_slots}
        slots = [slot for slot in slots if slot in wanted]
    created: list[str] = []
    updated: list[str] = []
    unchanged: list[str] = []
    released: list[str] = []
    ports: dict[str, int] = {}
    for slot in slots:
        info = plan[slot]
        name, port = str(info["name"]), int(info["port"])
        ports[name] = port
        path = target_dir / f"{name}.json"
        current = _read_json(path)
        desired = policy_doc(name, port, directory=directory, base=current)
        if current == desired:
            unchanged.append(name)
            continue
        (updated if isinstance(current, dict) else created).append(name)
        if not dry_run:
            _atomic_write_json(path, desired)
    for name in retire:
        path = target_dir / f"{name}.json"
        if not path.exists():
            continue
        released.append(name)
        if not dry_run:
            try:
                os.unlink(path)
            except OSError:
                pass
    # 端口不冲突：同一次落盘里 name→port 唯一，且不撞模板里已有的端口。
    tpl = template_ports(directory)
    mine = [p for n, p in ports.items() if n not in tpl]
    conflicts = sorted(
        {p for p in mine if mine.count(p) > 1} | {p for p in mine if p in set(tpl.values())}
    )
    return {
        "created": sorted(created),
        "updated": sorted(updated),
        "unchanged": sorted(unchanged),
        "released": sorted(released),
        "ports": dict(sorted(ports.items())),
        "conflicts": conflicts,
        "policy_dir": str(target_dir),
        "dry_run": bool(dry_run),
    }


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="派生 slot>4 的 Kaggle backend 名/端口（默认只打印，不写盘）"
    )
    parser.add_argument("--slug", default="balsercamps")
    parser.add_argument("--max-slots", type=int, default=TEMPLATED_SLOTS)
    parser.add_argument("--src-dir", default=str(RELAY_BACKENDS_DIR))
    parser.add_argument("--policy-dir", default="", help="给了才落盘（需显式 --apply）")
    parser.add_argument("--live-slot", type=int, action="append", default=None)
    parser.add_argument("--apply", action="store_true", help="真的写策略目录")
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.policy_dir:
        result = ensure_policies(
            args.policy_dir,
            slug=args.slug,
            max_slots=args.max_slots,
            live_slots=args.live_slot,
            directory=args.src_dir,
            dry_run=not args.apply,
        )
        print(json.dumps(result, ensure_ascii=False, indent=1))
        return 0 if not result["conflicts"] else 2
    plan = slot_ports(args.slug, args.max_slots, directory=args.src_dir)
    print(
        json.dumps(
            {str(slot): info for slot, info in plan.items()}, ensure_ascii=False, indent=1
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
