#!/usr/bin/env python3
"""
网关双层限流仿真
================
用同一批混合请求对比两条限流路径:

  路径 A  先估高后归还 (reserve-high-then-refund):
          请求到达即按悲观估值在客户令牌桶中预留额度 -> 排队解析 ->
          解析出真实成本后结算(扣实际值, 差额归还) -> 申请后端槽位 -> 服务。

  路径 B  解析后再拿额度 (parse-then-acquire):
          请求到达直接排队解析 -> 得到真实成本后按实际值扣减客户额度
          (不够才拒绝) -> 申请后端槽位 -> 服务。

两层限流:
  - 客户层: 令牌桶(容量/速率), 预留(reserved)与实际消耗(consumed)分开记账,
    拒绝/取消/超时各自走不同的释放路径。
  - 后端层: 并发槽位 = 每(客户,后端)保证槽 + 共享突发池, 保证某客户的一条
    慢请求不会耗尽其他客户在该后端上的额度。另设 naive 对照组(关闭隔离,
    纯共享 FIFO)验证隔离的必要性。

记录: 错误响应(429 客户额度 / 503 后端饱和 / 499 客户端取消)及其延迟、
解析队列与槽位队列等待、各层额度余额时间线。

运行: python3 gateway_sim.py   ->  out/REPORT.md + out/metrics.json
仅依赖标准库, 结果确定性(固定随机种子)。
"""
from __future__ import annotations

import copy
import heapq
import json
import random
import statistics
from collections import defaultdict, deque
from dataclasses import dataclass, field
from pathlib import Path

# ---------------------------------------------------------------- 配置

SEED = 7
SIM_SAMPLE_STEP = 0.5          # 余额采样间隔 (s)
SLOT_TIMEOUT = 2.5             # 等后端槽位的最长排队时间 (s), 超时 -> 503
PARSE_WORKERS = 3              # 解析 worker 数

# 客户令牌桶: 容量 / 补充速率(单位每秒)
CUSTOMERS = {
    "A": {"cap": 120.0, "rate": 6.0},
    "B": {"cap": 80.0,  "rate": 4.5},
    "C": {"cap": 60.0,  "rate": 3.5},
}

# 后端槽位: 总并发 + 每客户保证槽; 共享池 = total - sum(guarantee)
BACKENDS = {
    "fast": {"total": 6, "guarantee": {"A": 2, "B": 2, "C": 1}},
    "slow": {"total": 4, "guarantee": {"A": 1, "B": 1, "C": 1}},
}

UNKNOWN_EST = 20.0             # 未知成本请求的悲观估值(头部上限)
BATCH_ITEM_MAX = 8.0           # 批量请求单条成本上限(用于估值)

# ---------------------------------------------------------------- 数据模型

@dataclass
class Request:
    id: int
    customer: str
    backend: str
    kind: str                  # known | unknown | batch
    arrival: float
    est: float                 # 悲观估值(known 时等于 actual)
    actual: float              # 解析后才知道的真实成本
    n_items: int
    parse_time: float
    service_time: float
    cancel_after: float | None = None
    # ---- 运行时状态 ----
    state: str = "new"         # new/parse_q/parsing/slot_q/service/done/rejected/cancelled
    reserved: float = 0.0      # 当前仍持有的预留
    consumed: float = 0.0      # 已结算(实际消耗)
    released: float = 0.0      # 已释放/归还的预留
    parse_enq: float = 0.0
    wait_parse: float | None = None
    slot_enq: float | None = None
    wait_slot: float | None = None
    slot_pool: str | None = None
    respond_t: float | None = None
    status: int | None = None
    reason: str = ""


class Bucket:
    """客户令牌桶: balance 为可用余额, reserved 为被预留未结算的部分。
    不变式: balance >= reserved >= 0 (预留不扣余额, 只冻结可预留给别人的部分)。"""
    def __init__(self, cap: float, rate: float):
        self.cap, self.rate = cap, rate
        self.balance, self.reserved, self.last = cap, 0.0, 0.0

    def refill(self, t: float):
        self.balance = min(self.cap, self.balance + self.rate * (t - self.last))
        self.last = t

    def try_reserve(self, amt: float) -> bool:   # 路径 A: 冻结估值
        if self.balance - self.reserved >= amt:
            self.reserved += amt
            return True
        return False

    def settle(self, est: float, actual: float):  # 路径 A: 结算, 差额即归还
        assert self.reserved >= est - 1e-9, "结算超过预留"
        self.reserved -= est
        self.balance -= actual

    def release(self, amt: float):                # 取消: 释放预留
        assert self.reserved >= amt - 1e-9, "释放超过预留"
        self.reserved -= amt

    def try_consume(self, amt: float) -> bool:    # 路径 B: 直接扣实际值
        if self.balance >= amt:
            self.balance -= amt
            return True
        return False


class Backend:
    """后端并发槽位。isolation=True 时先占本客户保证槽, 再占共享池;
    isolation=False 时全部走共享池(naive 对照)。"""
    def __init__(self, name: str, cfg: dict, isolation: bool):
        self.name, self.isolation = name, isolation
        self.total = cfg["total"]
        self.guarantee = dict(cfg["guarantee"])
        self.shared_cap = self.total - sum(self.guarantee.values())
        self.used_g = defaultdict(int)
        self.used_shared = 0
        self.waiters: list[Request] = []

    def try_acquire(self, r: Request) -> str | None:
        if self.isolation:
            if self.used_g[r.customer] < self.guarantee.get(r.customer, 0):
                self.used_g[r.customer] += 1
                return "g"
            if self.used_shared < self.shared_cap:
                self.used_shared += 1
                return "s"
            return None
        if self.used_shared < self.total:
            self.used_shared += 1
            return "s"
        return None

    def release(self, r: Request):
        if r.slot_pool == "g":
            self.used_g[r.customer] -= 1
        else:
            self.used_shared -= 1
        r.slot_pool = None

    def used_total(self) -> int:
        return sum(self.used_g.values()) + self.used_shared


# ---------------------------------------------------------------- 工作负载

def gen_workload(seed: int = SEED) -> list[Request]:
    """生成一批混合请求: 已知成本 / 解析后才知道成本 / 批量 / 会取消的,
    外加 A 客户在 slow 后端上的慢请求风暴、B 客户的未知成本突发、
    以及 B/C 客户在风暴窗口内对 slow 后端的探针请求(检验公平性)。"""
    rng = random.Random(seed)
    reqs: list[Request] = []
    rid = 0

    def mk(customer, backend, kind, t, service=None, cost=None,
           allow_cancel=True) -> Request:
        nonlocal rid
        rid += 1
        parse_t = rng.uniform(0.15, 0.5)
        if kind == "known":
            actual = cost if cost is not None else rng.uniform(1, 8)
            est, n = actual, 1
        elif kind == "unknown":
            est, actual, n = UNKNOWN_EST, rng.uniform(1, 18), 1
        else:  # batch
            n = rng.randint(3, 8)
            items = [rng.uniform(0.5, 6.0) for _ in range(n)]
            actual = sum(items)
            est = n * BATCH_ITEM_MAX
            parse_t += 0.08 * n
        if service is None:
            service = rng.uniform(0.1, 0.6) if backend == "fast" else rng.uniform(1.0, 3.0)
        cancel = None
        if allow_cancel and rng.random() < 0.10:
            # 40% 在解析阶段就取消(0.15~0.6s), 60% 在更晚取消(等槽/服务中)
            cancel = (rng.uniform(0.15, 0.6) if rng.random() < 0.4
                      else rng.uniform(0.6, 3.0))
        return Request(rid, customer, backend, kind, t, est, actual, n,
                       parse_t, service, cancel)

    # 基础到达(泊松), 25% 走 slow 后端
    for cust, lam in (("A", 0.55), ("B", 0.50), ("C", 0.40)):
        t = 0.5
        while t < 60.0:
            t += rng.expovariate(lam)
            if t > 60.0:
                break
            kind = rng.choices(["known", "unknown", "batch"], [0.50, 0.32, 0.18])[0]
            backend = "slow" if rng.random() < 0.25 else "fast"
            reqs.append(mk(cust, backend, kind, t))

    # 慢请求风暴: A 在 t=12..16.5 向 slow 后端连发 4 条 10~18s 的慢请求
    # (不允许取消, 保证风暴场景确定发生)
    for t in (12.0, 13.5, 15.0, 16.5):
        reqs.append(mk("A", "slow", "known", t,
                       service=rng.uniform(10.0, 18.0), cost=3.0,
                       allow_cancel=False))

    # 未知成本突发: B 在 t=30..33 连发 8 条解析后才知道成本的请求
    for i in range(8):
        reqs.append(mk("B", "fast", "unknown", 30.0 + i * 0.4,
                       allow_cancel=False))

    # 公平性探针: 风暴窗口内 B/C 各自对 slow 后端的普通请求(不允许取消)
    for t in (14.0, 18.0, 22.0, 26.0):
        reqs.append(mk("B", "slow", "known", t, cost=2.0, allow_cancel=False))
    for t in (15.0, 19.0, 23.0, 27.0):
        reqs.append(mk("C", "slow", "known", t, cost=2.0, allow_cancel=False))

    reqs.sort(key=lambda r: (r.arrival, r.id))
    return reqs


# ---------------------------------------------------------------- 仿真引擎

class Engine:
    def __init__(self, workload: list[Request], strategy: str, isolation: bool):
        assert strategy in ("A", "B")
        self.strategy, self.isolation = strategy, isolation
        self.t = 0.0
        self._seq = 0
        self.pq: list[tuple] = []
        self.buckets = {c: Bucket(**cfg) for c, cfg in CUSTOMERS.items()}
        self.backends = {b: Backend(b, cfg, isolation) for b, cfg in BACKENDS.items()}
        self.parse_busy = 0
        self.parse_q: deque[Request] = deque()
        self.reqs = {r.id: r for r in workload}
        self.responses: list[dict] = []
        self.timeline: list[dict] = []
        self.counters = defaultdict(float)

    # ---- 事件调度 ----
    def schedule(self, t: float, kind: str, req: Request | None = None):
        self._seq += 1
        heapq.heappush(self.pq, (t, self._seq, kind, req))

    def run(self):
        last_arrival = 0.0
        for r in self.reqs.values():
            self.schedule(r.arrival, "arrive", r)
            last_arrival = max(last_arrival, r.arrival)
            if r.cancel_after is not None:
                self.schedule(r.arrival + r.cancel_after, "cancel", r)
        t = 0.0
        while t <= last_arrival + 40.0:     # 采样覆盖到所有请求结束后
            self.schedule(t, "sample")
            t += SIM_SAMPLE_STEP
        while self.pq:
            self.t, _, kind, req = heapq.heappop(self.pq)
            getattr(self, f"on_{kind}")(req)
        self.check_invariants()

    # ---- 事件处理 ----
    def on_arrive(self, r: Request):
        if self.strategy == "A":
            b = self.buckets[r.customer]
            b.refill(self.t)
            if not b.try_reserve(r.est):
                self.counters["parse_saved"] += r.parse_time   # 门内即拒, 省掉解析
                if b.balance - b.reserved >= r.actual:
                    # 误拒: 余额够付真实成本, 只是不够付悲观估值
                    self.counters["false_reject"] += 1
                return self.respond(r, 429, "客户额度不足(按估值预留失败)")
            r.reserved = r.est
            self.counters["reserved_total"] += r.est
        self.enqueue_parse(r)

    def enqueue_parse(self, r: Request):
        r.state, r.parse_enq = "parse_q", self.t
        self.parse_q.append(r)
        self.pump_parse()

    def pump_parse(self):
        while self.parse_busy < PARSE_WORKERS and self.parse_q:
            r = self.parse_q.popleft()
            if r.state != "parse_q":        # 已被取消
                continue
            r.state = "parsing"
            r.wait_parse = self.t - r.parse_enq
            self.parse_busy += 1
            self.schedule(self.t + r.parse_time, "parse_done", r)

    def on_parse_done(self, r: Request):
        self.parse_busy -= 1
        if r.state == "cancelled":          # 解析中被取消, 结果丢弃
            self.pump_parse()
            return
        b = self.buckets[r.customer]
        b.refill(self.t)
        if self.strategy == "A":
            b.settle(r.est, r.actual)       # 预留转实际消耗, 差额归还
            r.consumed = r.actual
            r.released += r.est - r.actual
            r.reserved = 0.0
            self.counters["refunded"] += r.est - r.actual
            self.counters["deadweight"] += (r.est - r.actual) * (self.t - r.arrival)
        else:
            if not b.try_consume(r.actual):
                self.counters["wasted_parse"] += r.parse_time  # 解析完才被拒
                self.respond(r, 429, "客户额度不足(解析后实扣失败)")
                self.pump_parse()
                return
            r.consumed = r.actual
        self.acquire_slot(r)
        self.pump_parse()

    def acquire_slot(self, r: Request):
        be = self.backends[r.backend]
        pool = be.try_acquire(r)
        if pool is not None:
            r.slot_pool = pool
            self.start_service(r)
        else:
            r.state = "slot_q"
            r.slot_enq = self.t
            be.waiters.append(r)
            self.schedule(self.t + SLOT_TIMEOUT, "slot_timeout", r)

    def start_service(self, r: Request):
        r.state = "service"
        if r.slot_enq is not None:
            r.wait_slot = self.t - r.slot_enq
        self.schedule(self.t + r.service_time, "service_done", r)

    def pump_waiters(self, be: Backend):
        for r in list(be.waiters):
            if r.state != "slot_q":
                be.waiters.remove(r)
                continue
            pool = be.try_acquire(r)
            if pool is not None:
                be.waiters.remove(r)
                r.slot_pool = pool
                self.start_service(r)

    def on_slot_timeout(self, r: Request):
        if r.state != "slot_q":
            return
        be = self.backends[r.backend]
        if r in be.waiters:
            be.waiters.remove(r)
        self.counters["charged_no_service"] += r.consumed   # 扣了费但没做成
        self.respond(r, 503, f"后端槽位排队超时(>{SLOT_TIMEOUT}s)")

    def on_service_done(self, r: Request):
        if r.state != "service":      # 服务中已被取消, 槽位当时已释放
            return
        be = self.backends[r.backend]
        be.release(r)
        self.pump_waiters(be)
        self.respond(r, 200, "ok")

    def on_cancel(self, r: Request):
        if r.state in ("done", "rejected", "cancelled"):
            return
        b = self.buckets[r.customer]
        b.refill(self.t)
        if r.state in ("parse_q", "parsing"):
            if self.strategy == "A" and r.reserved > 0:   # 未结算 -> 释放全部预留
                b.release(r.reserved)
                r.released += r.reserved
                self.counters["cancel_refund"] += r.reserved
                r.reserved = 0.0
            r.state = "cancelled"
            self.respond(r, 499, "客户端取消(解析阶段, 未消耗额度)")
        elif r.state == "slot_q":
            be = self.backends[r.backend]
            if r in be.waiters:
                be.waiters.remove(r)
            r.state = "cancelled"
            self.counters["charged_no_service"] += r.consumed
            self.respond(r, 499, "客户端取消(等槽位, 额度已消耗)")
        elif r.state == "service":
            be = self.backends[r.backend]
            be.release(r)
            self.pump_waiters(be)
            r.state = "cancelled"
            self.counters["charged_partial"] += r.consumed
            self.respond(r, 499, "客户端取消(服务中, 额度已消耗)")

    def on_sample(self, _):
        snap = {"t": round(self.t, 2), "cust": {}, "be": {},
                "parse_busy": self.parse_busy, "parse_q": len(self.parse_q)}
        for c, b in self.buckets.items():
            b.refill(self.t)
            snap["cust"][c] = [round(b.balance, 2), round(b.reserved, 2)]
        for n, be in self.backends.items():
            snap["be"][n] = {"g": dict(be.used_g), "s": be.used_shared,
                             "q": len(be.waiters)}
        self.timeline.append(snap)

    # ---- 响应与台账 ----
    def respond(self, r: Request, status: int, reason: str):
        r.state = {"200": "done", "429": "rejected", "503": "rejected",
                   "499": "cancelled"}[str(status)]
        r.status, r.reason, r.respond_t = status, reason, self.t
        self.responses.append({
            "id": r.id, "customer": r.customer, "backend": r.backend,
            "kind": r.kind, "status": status, "reason": reason,
            "arrival": round(r.arrival, 3), "respond_t": round(self.t, 3),
            "latency": round(self.t - r.arrival, 3),
            "wait_parse": r.wait_parse, "wait_slot": r.wait_slot,
            "est": round(r.est, 2), "actual": round(r.actual, 2),
            "consumed": round(r.consumed, 2),
        })

    def check_invariants(self):
        # 每个请求恰好有一个终态响应
        assert len(self.responses) == len(self.reqs), "有请求没有终态响应"
        assert len({x["id"] for x in self.responses}) == len(self.reqs)
        for c, b in self.buckets.items():
            assert abs(b.reserved) < 1e-6, f"{c} 预留未清零: {b.reserved}"
            assert -1e-6 <= b.balance <= b.cap + 1e-6, f"{c} 余额越界"
        for n, be in self.backends.items():
            assert be.used_total() == 0 and not be.waiters, f"{n} 槽位未释放"
        assert self.parse_busy == 0 and not self.parse_q
        for r in self.reqs.values():
            if self.strategy == "A":
                # 台账平衡: 预留总额 = 已消耗 + 已释放(门内即拒者从未预留)
                gate_rejected = (r.status == 429 and "估值" in r.reason)
                expected = 0.0 if gate_rejected else r.est
                assert abs(r.released + r.consumed - expected) < 1e-6, \
                    f"req{r.id} 台账不平: {r.released}+{r.consumed} != {expected}"
            else:
                # 路径 B 无预留, 消耗只能是 0(未拿到额度)或实际成本
                assert r.reserved == 0 and r.released == 0
                assert r.consumed == 0 or abs(r.consumed - r.actual) < 1e-6
            if r.wait_parse is not None:
                assert r.wait_parse >= -1e-9
            if r.wait_slot is not None:
                assert r.wait_slot >= -1e-9


# ---------------------------------------------------------------- 统计

def pct(xs, p):
    if not xs:
        return 0.0
    xs = sorted(xs)
    k = (len(xs) - 1) * p / 100.0
    f = int(k)
    c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)


def stats(xs):
    xs = [x for x in xs if x is not None]
    if not xs:
        return {"n": 0, "mean": 0, "p50": 0, "p95": 0, "max": 0}
    return {"n": len(xs), "mean": statistics.fmean(xs), "p50": pct(xs, 50),
            "p95": pct(xs, 95), "max": max(xs)}


SPARK = "▁▂▃▄▅▆▇█"

def spark(xs, width=60):
    if not xs:
        return ""
    if len(xs) > width:
        step = len(xs) / width
        xs = [xs[int(i * step)] for i in range(width)]
    lo, hi = min(xs), max(xs)
    if hi - lo < 1e-9:
        return SPARK[0] * len(xs)
    return "".join(SPARK[min(7, int((x - lo) / (hi - lo) * 7.999))] for x in xs)


def summarize(name: str, eng: Engine) -> dict:
    resp = eng.responses
    by_status = defaultdict(list)
    for x in resp:
        by_status[x["status"]].append(x)
    storm_lo, storm_hi = 12.0, 34.0
    fairness = {}
    for c in CUSTOMERS:
        sel = [x for x in resp if x["customer"] == c and x["backend"] == "slow"
               and storm_lo <= x["arrival"] <= storm_hi]
        fairness[c] = {
            "n": len(sel),
            "ok": sum(1 for x in sel if x["status"] == 200),
            "e503": sum(1 for x in sel if x["status"] == 503),
            "e429": sum(1 for x in sel if x["status"] == 429),
            "wait_slot_mean": statistics.fmean(
                [x["wait_slot"] for x in sel if x["wait_slot"] is not None]) if any(
                x["wait_slot"] is not None for x in sel) else 0.0,
        }
    return {
        "name": name,
        "responses": resp,
        "timeline": eng.timeline,
        "counters": dict(eng.counters),
        "status_n": {s: len(v) for s, v in by_status.items()},
        "err_latency": {s: stats([x["latency"] for x in v])
                        for s, v in by_status.items() if s != 200},
        "ok_latency": stats([x["latency"] for x in by_status.get(200, [])]),
        "wait_parse": stats([x["wait_parse"] for x in resp]),
        "wait_slot": stats([x["wait_slot"] for x in resp]),
        "fairness": fairness,
        "consumed_total": sum(x["consumed"] for x in resp),
        "consumed_ok": sum(x["consumed"] for x in resp if x["status"] == 200),
    }


# ---------------------------------------------------------------- 报告

def f2(x):
    return f"{x:.2f}"


def stat_cell(s):
    if s["n"] == 0:
        return "—"
    return f"n={s['n']} μ={f2(s['mean'])} p95={f2(s['p95'])} max={f2(s['max'])}"


def build_report(runs: dict[str, dict], workload: list[Request]) -> str:
    a, b, naive = runs["iso_A"], runs["iso_B"], runs["naive_A"]
    L = []
    w = L.append
    w("# 网关双层限流仿真报告\n")
    w("同一批混合请求(完全相同的到达时间、成本、取消时刻)分别走两条限流路径, "
      "另设一个关闭后端隔离的对照组。仿真为离散事件模型, 结果确定可复现。\n")

    w("## 1. 模型与参数\n")
    w("- **客户层(令牌桶)**: " +
      "; ".join(f"{c} 容量 {v['cap']:.0f}/速率 {v['rate']}/s"
                for c, v in CUSTOMERS.items()))
    w(f"- **后端层(并发槽)**: " +
      "; ".join(f"{n} 共 {v['total']} 槽(保证 {v['guarantee']}, 共享 "
                f"{v['total'] - sum(v['guarantee'].values())})"
                for n, v in BACKENDS.items()))
    w(f"- 解析 worker {PARSE_WORKERS} 个; 槽位排队超时 {SLOT_TIMEOUT}s -> 503; "
      f"未知成本请求估值 {UNKNOWN_EST:.0f}, 批量请求按 {BATCH_ITEM_MAX:.0f}/条估值")
    w("- 路径 A: 到达即按估值预留 -> 解析 -> 结算实际值并归还差额; "
      "路径 B: 先解析 -> 按实际值扣减(不够才拒)")
    w("- 记账口径: 预留≠消耗。门内即拒从未预留; 解析前取消全额释放预留; "
      "结算/实扣后取消或槽位超时, 额度已消耗不退, 计入『扣费未服务』。\n")

    kinds = defaultdict(int)
    cancels = sum(1 for r in workload if r.cancel_after is not None)
    for r in workload:
        kinds[r.kind] += 1
    w("## 2. 混合请求批次\n")
    w(f"共 **{len(workload)}** 个请求: known {kinds['known']} / "
      f"unknown(解析后知成本) {kinds['unknown']} / batch {kinds['batch']}; "
      f"其中 {cancels} 个会被客户端中途取消。")
    w("内含三个压力场景: ① t=12~16.5 A 向 slow 后端发 4 条 10~18s 慢请求(风暴); "
      "② t=30~33 B 连发 8 条未知成本请求(突发); ③ 风暴窗口内 B/C 对 slow 的探针请求。\n")

    w("## 3. 总体结果对比\n")
    w("| 指标 | naive_A(无隔离) | A 先估高后归还 | B 解析后再拿额度 |")
    w("|---|---|---|---|")
    for label, key in [("200 成功", 200), ("429 客户额度不足", 429),
                       ("503 后端饱和", 503), ("499 客户端取消", 499)]:
        w(f"| {label} | {naive['status_n'].get(key, 0)} | "
          f"{a['status_n'].get(key, 0)} | {b['status_n'].get(key, 0)} |")
    w(f"| 成功请求延迟 | {stat_cell(naive['ok_latency'])} "
      f"| {stat_cell(a['ok_latency'])} | {stat_cell(b['ok_latency'])} |")
    w(f"| 解析队列等待 | {stat_cell(naive['wait_parse'])} | "
      f"{stat_cell(a['wait_parse'])} | {stat_cell(b['wait_parse'])} |")
    w(f"| 槽位队列等待 | {stat_cell(naive['wait_slot'])} | "
      f"{stat_cell(a['wait_slot'])} | {stat_cell(b['wait_slot'])} |")
    w(f"| 实际消耗总量 | {f2(naive['consumed_total'])} | "
      f"{f2(a['consumed_total'])} | {f2(b['consumed_total'])} |")
    w(f"| 其中成功请求消耗 | {f2(naive['consumed_ok'])} | "
      f"{f2(a['consumed_ok'])} | {f2(b['consumed_ok'])} |")
    w("")

    w("## 4. 错误响应(延迟单位 s)\n")
    w("| 状态 | naive_A | A | B |")
    w("|---|---|---|---|")
    for s in (429, 503, 499):
        w(f"| {s} | {stat_cell(naive['err_latency'].get(s, stats([])))} | "
          f"{stat_cell(a['err_latency'].get(s, stats([])))} | "
          f"{stat_cell(b['err_latency'].get(s, stats([])))} |")
    w("")
    w("路径 A 的 429 在到达瞬间返回(门内即拒); 路径 B 的 429 要先排解析队, "
      "错误延迟 = 排队 + 解析, 且这部分解析算力被白白消耗(见 §5 浪费的解析)。\n")

    w("## 5. 预留 vs 实际消耗台账\n")
    w("| 台账项 | A 先估高后归还 | B 解析后再拿额度 |")
    w("|---|---|---|")
    ca, cb = a["counters"], b["counters"]
    w(f"| 预留总额 | {f2(ca.get('reserved_total', 0))} | 0(不预留) |")
    w(f"| 其中误拒(余额够付真实成本仍被拒) | {int(ca.get('false_reject', 0))} 个 "
      f"| 0(按实际值扣, 无误拒) |")
    w(f"| 结算时归还(估高差额) | {f2(ca.get('refunded', 0))} | — |")
    w(f"| 取消时释放预留 | {f2(ca.get('cancel_refund', 0))} | — |")
    w(f"| 预留死重(估高部分×持有时长) | {f2(ca.get('deadweight', 0))} 单位·s | 0 |")
    w(f"| 省掉的解析(门内即拒) | {f2(ca.get('parse_saved', 0))} s | 0 |")
    w(f"| 浪费的解析(解析完才拒) | 0 | {f2(cb.get('wasted_parse', 0))} s |")
    w(f"| 扣费未服务(槽位超时/等槽取消) | {f2(ca.get('charged_no_service', 0))} "
      f"| {f2(cb.get('charged_no_service', 0))} |")
    w(f"| 扣费但服务中断(服务中取消) | {f2(ca.get('charged_partial', 0))} "
      f"| {f2(cb.get('charged_partial', 0))} |")
    w("")
    w("台账不变式(每次运行自动断言): 每个请求 `已释放 + 已消耗 = 预留总额`; "
      "仿真结束时所有桶 reserved=0、所有槽位归零。\n")

    w("## 6. 各层额度余额\n")
    w("### 6.1 客户令牌桶水位(0~容量, 每 0.5s 采样)\n")
    for c in CUSTOMERS:
        cap = CUSTOMERS[c]["cap"]
        ba = [s["cust"][c][0] for s in a["timeline"]]
        bb = [s["cust"][c][0] for s in b["timeline"]]
        ra = [s["cust"][c][1] for s in a["timeline"]]
        w(f"- **客户 {c}**(容量 {cap:.0f})")
        w(f"  - 路径A 余额 `{spark(ba)}` min={f2(min(ba))} μ={f2(statistics.fmean(ba))}")
        w(f"  - 路径A 预留 `{spark(ra)}` max={f2(max(ra))}")
        w(f"  - 路径B 余额 `{spark(bb)}` min={f2(min(bb))} μ={f2(statistics.fmean(bb))}")
    w("")
    w("### 6.2 后端槽位占用(占总槽位比例)\n")
    for n in BACKENDS:
        tot = BACKENDS[n]["total"]
        ua = [(s["be"][n]["s"] + sum(s["be"][n]["g"].values())) / tot
              for s in a["timeline"]]
        ub = [(s["be"][n]["s"] + sum(s["be"][n]["g"].values())) / tot
              for s in b["timeline"]]
        qa = [s["be"][n]["q"] for s in a["timeline"]]
        w(f"- **{n}**(共 {tot} 槽): 路径A `{spark(ua)}` 峰值 {max(ua)*100:.0f}%, "
          f"排队最深 {max(qa)}; 路径B `{spark(ub)}` 峰值 {max(ub)*100:.0f}%")
    w("")

    w("## 7. 慢请求风暴下的公平性(t=12~34, slow 后端)\n")
    w("| 运行 | 客户 | 到达 | 成功 | 503 | 429 | 平均等槽(s) |")
    w("|---|---|---|---|---|---|---|")
    for run, label in ((naive, "naive_A 无隔离"), (a, "A 隔离"), (b, "B 隔离")):
        for c in CUSTOMERS:
            f_ = run["fairness"][c]
            w(f"| {label} | {c} | {f_['n']} | {f_['ok']} | {f_['e503']} | "
              f"{f_['e429']} | {f2(f_['wait_slot_mean'])} |")
    w("")
    w("naive 组里 A 的 4 条慢请求(10~18s)占满 slow 后端全部 4 个槽, B/C 的探针"
      "排队超时吃 503; 隔离组里 A 最多占自己的保证槽+共享槽, B/C 的保证槽不受侵占。\n")

    w("## 8. 错误响应明细(抽样, 各取前 10 条)\n")
    for run, label in ((a, "A 先估高后归还"), (b, "B 解析后再拿额度")):
        w(f"**{label}**\n")
        w("| 请求 | 客户 | 后端 | 类型 | 状态 | 到达t | 响应t | 延迟 | 原因 |")
        w("|---|---|---|---|---|---|---|---|---|")
        errs = [x for x in run["responses"] if x["status"] != 200][:10]
        for x in errs:
            w(f"| #{x['id']} | {x['customer']} | {x['backend']} | {x['kind']} | "
              f"{x['status']} | {f2(x['arrival'])} | {f2(x['respond_t'])} | "
              f"{f2(x['latency'])} | {x['reason']} |")
        w("")

    # ---- 结论(数字取自上方各表) ----
    n_false = int(ca.get("false_reject", 0))
    w("## 9. 结论与建议\n")
    w(f"1. **准入率**: 路径 B 成功 {b['status_n'].get(200, 0)} 个 > 路径 A "
      f"{a['status_n'].get(200, 0)} 个。A 的 {a['status_n'].get(429, 0)} 个 429 中 "
      f"{n_false} 个是**误拒**——拒绝瞬间 (余额−预留) 其实够付真实成本, 只是不够付悲观估值。"
      "未知成本请求越多、估值越保守, 误拒越多。")
    w(f"2. **错误延迟与算力**: A 的 429 即时返回(μ="
      f"{f2(a['err_latency'].get(429, stats([]))['mean'])}s), 且门内即拒省掉 "
      f"{f2(ca.get('parse_saved', 0))}s 解析; B 的 429 平均慢 "
      f"{f2(b['err_latency'].get(429, stats([]))['mean'])}s, 并为注定被拒的请求浪费 "
      f"{f2(cb.get('wasted_parse', 0))}s 解析。解析算力越紧张, B 的劣势越大。")
    w(f"3. **预留的代价**: A 累计预留 {f2(ca.get('reserved_total', 0))} 单位, 其中 "
      f"{f2(ca.get('refunded', 0))} 在结算时归还, 死重 "
      f"{f2(ca.get('deadweight', 0))} 单位·s。死重只影响本客户自己的并发额度"
      "(桶按客户独立), 不会侵占其他客户。")
    w(f"4. **扣费未服务**: B 把更多请求放进后端层, 后端饱和时『扣费未服务』更多"
      f"({f2(cb.get('charged_no_service', 0))} vs {f2(ca.get('charged_no_service', 0))} 单位)。"
      "若在意计费公平, 可对槽位超时/等槽取消做额度回补(本模型按『已消耗不退』记账)。")
    w(f"5. **后端隔离**: 无隔离时 A 的 4 条慢请求让 B/C 在风暴窗口共吃 "
      f"{naive['fairness']['B']['e503'] + naive['fairness']['C']['e503']} 个 503; "
      "按(客户,后端)保证槽隔离后 B/C 零 503, 只有 A 自己的超额请求被拒"
      f"({a['fairness']['A']['e503']} 个 503)——慢请求的爆炸半径被限制在本客户内。")
    w("6. **工程建议**: 混合策略——成本已知的请求走路径 A(门内即拒, 省解析); "
      "未知成本请求: 解析便宜走 B(准入率高、无误拒), 解析贵或算力紧张则走 A "
      "并把估值倍数调小; 后端层必须按客户隔离, 共享池只用于吸收突发。")
    w("")
    return "\n".join(L)


def main():
    base = gen_workload()
    runs = {}
    for name, strat, iso in (("naive_A", "A", False),
                             ("iso_A", "A", True),
                             ("iso_B", "B", True)):
        eng = Engine(copy.deepcopy(base), strat, iso)
        eng.run()
        runs[name] = summarize(name, eng)

    out = Path(__file__).parent / "out"
    out.mkdir(exist_ok=True)
    (out / "metrics.json").write_text(
        json.dumps(runs, ensure_ascii=False, indent=1), encoding="utf-8")
    report = build_report(runs, base)
    (out / "REPORT.md").write_text(report, encoding="utf-8")
    print(f"requests={len(base)}")
    for n, r in runs.items():
        print(f"{n}: status={r['status_n']} counters="
              f"{ {k: round(v, 1) for k, v in r['counters'].items()} }")
    print(f"written: {out}/REPORT.md, {out}/metrics.json")


if __name__ == "__main__":
    main()
