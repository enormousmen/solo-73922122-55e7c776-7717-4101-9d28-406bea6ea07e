"""全局 EXPLAIN ANALYZE 并发调度器。

所有轮次合计最多同时运行 ``MAX_CONCURRENT_EXPLAIN`` 条
``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)``（默认 3，可用环境变量
``EXPLAIN_MAX_CONCURRENT`` 覆盖）。

规则
----
* 每次入队是一个独立任务；任务按提交顺序排进 FIFO 队列，
  有空位时严格按入队顺序启动；
* 一个步骤的两组（默认组、强制自定义组）是两次独立入队，
  默认组先入队、强制自定义组随后——因此有两个空位时两组同时开跑，
  只有一个空位时默认组先跑、自定义组等下一个空位；
* 任务结束（无论成功还是失败）立即释放名额，并按入队顺序唤醒后续任务；
* 调度器与轮次解耦：轮次的 ``run_all`` 仍是“上一步记入历史后才入队下一步”，
  跨轮次的并行由本调度器统一收口。
"""
from __future__ import annotations

import threading
from collections import deque
from concurrent.futures import Future
from typing import Any, Callable

from .config import MAX_CONCURRENT_EXPLAIN


class ExplainScheduler:
    """固定名额的 FIFO 调度器（线程安全）。"""

    def __init__(self, max_concurrent: int = MAX_CONCURRENT_EXPLAIN):
        if max_concurrent < 1:
            raise ValueError("max_concurrent 必须 >= 1")
        self._max = int(max_concurrent)
        self._cond = threading.Condition()
        self._pending: deque[tuple[Future, Callable, tuple, dict]] = deque()
        self._running = 0
        # 统计信息：供 /api/scheduler 与端到端自测核对并发上限
        self._submitted = 0
        self._finished = 0
        self._high_water = 0

    # ------------------------------------------------------------------ api
    def submit(self, fn: Callable, *args: Any, **kwargs: Any) -> Future:
        """入队一个任务，返回 Future；有空位时按入队顺序立即启动。"""
        fut: Future = Future()
        with self._cond:
            self._pending.append((fut, fn, args, kwargs))
            self._submitted += 1
            self._pump_locked()
        return fut

    def stats(self) -> dict[str, int]:
        with self._cond:
            return {
                "max_concurrent": self._max,
                "running": self._running,
                "queued": len(self._pending),
                "submitted": self._submitted,
                "finished": self._finished,
                "high_water": self._high_water,
            }

    def reset_stats(self) -> None:
        """清零累计统计（自测用）；不影响正在运行 / 排队的任务。"""
        with self._cond:
            self._submitted = len(self._pending) + self._running
            self._finished = 0
            self._high_water = self._running

    # -------------------------------------------------------------- internals
    def _pump_locked(self) -> None:
        """在持有 ``_cond`` 的前提下，按 FIFO 把任务放进空位。"""
        while self._running < self._max and self._pending:
            fut, fn, args, kwargs = self._pending.popleft()
            if not fut.set_running_or_notify_cancel():
                continue
            self._running += 1
            if self._running > self._high_water:
                self._high_water = self._running
            threading.Thread(
                target=self._run,
                args=(fut, fn, args, kwargs),
                name="explain-worker",
                daemon=True,
            ).start()

    def _run(self, fut: Future, fn: Callable, args: tuple, kwargs: dict) -> None:
        try:
            fut.set_result(fn(*args, **kwargs))
        except BaseException as exc:  # noqa: BLE001 - 保证等待方能拿到结果、名额必释放
            fut.set_exception(exc)
        finally:
            with self._cond:
                self._running -= 1
                self._finished += 1
                self._pump_locked()
                self._cond.notify_all()


#: 全局单例：所有轮次共用一个调度器，合计最多 3 条 EXPLAIN ANALYZE 同时运行
scheduler = ExplainScheduler()
