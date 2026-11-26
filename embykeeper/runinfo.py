from __future__ import annotations

from asyncio import Event
import asyncio
from datetime import datetime, timedelta, timezone
from enum import IntEnum, auto
from typing import TYPE_CHECKING, Callable, Dict, List, Optional
import random
import string
from loguru import logger

from rich.text import Text
from pydantic import BaseModel, Field, PrivateAttr

from .utils import to_iterable
from .cache import cache

if TYPE_CHECKING:
    from loguru import Logger

_running_runs: Dict[str, RunContext] = {}

# 运行记录只保留最近 14 天: cache 里的 runinfo 从未清理, 已积到上万条
# (2026-11-06 实测 11317 条), 一次取回全部要 1.86 秒, 数据转圈久。
# list_all 在取回后把 14 天前的旧记录批量删掉, 以后不再越积越多。
_RUNINFO_RETENTION_DAYS = 14


def _is_stale_run(ctx: "RunContext") -> bool:
    """运行记录是否早于保留期 (14 天前), 是则应删掉。

    没有 start_time 的记录无法判断新旧, 为安全起见保留。
    """
    if ctx.start_time is None:
        return False
    start = _normalize_datetime(ctx.start_time)
    return start < _now() - timedelta(days=_RUNINFO_RETENTION_DAYS)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _normalize_datetime(value: Optional[datetime]) -> datetime:
    if value is None:
        return _now()
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


class RunStatus(IntEnum):
    CATAGORY = auto()
    PENDING = auto()
    INITIALIZING = auto()
    RUNNING = auto()
    SUCCESS = auto()
    NONEED = auto()
    FAIL = auto()
    CANCELLED = auto()
    ERROR = auto()
    SKIP = auto()
    IGNORE = auto()
    RESCHEDULE = auto()


class LogRecord(BaseModel):
    level: str
    message: str
    time: datetime


class RunContext(BaseModel):
    _finished: Event = PrivateAttr(default_factory=Event)
    _started: Event = PrivateAttr(default_factory=Event)
    _cancel: Callable = PrivateAttr(default=None)
    _handler_id: int = PrivateAttr(default=None)

    id: str
    parent_ids: List[str] = Field(default_factory=list)
    description: Optional[str] = None
    status: RunStatus = RunStatus.PENDING
    status_info: Optional[str] = None
    log: List[LogRecord] = Field(default_factory=list)
    duration: Optional[float] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    next_time: Optional[datetime] = None
    reschedule: Optional[int] = None

    def start(self, status: RunStatus = RunStatus.RUNNING):
        """开始任务, 设置开始时间和状态"""
        self.start_time = _now()
        self.set(status)
        self._started.set()

    def set(self, status: RunStatus = None):
        """设置状态"""

        if status:
            self.status = status

    def finish(self, status: RunStatus = None, status_info: str = None):
        """完成任务, 记录状态和时间, 并保存到缓存"""

        # 设置结束状态
        self.set(status)
        if status_info:
            self.status_info = status_info
        self.end_time = _now()

        # 计算持续时间
        if self.start_time:
            self.duration = (self.end_time - self.start_time).total_seconds()

        # 从运行中任务列表移除
        if self.id in _running_runs:
            del _running_runs[self.id]

        # 设置完成事件
        self._finished.set()

        # 移除logger handler
        if self._handler_id is not None:
            try:
                logger.remove(self._handler_id)
            except ValueError:
                pass

        # 保存到缓存
        self.save()

        return self

    def save(self):
        """保存当前任务到缓存"""
        cache.set(f"runinfo.{self.id}", self.model_dump_json())

    @classmethod
    def cancel_all(cls):
        """取消所有运行中的任务"""
        for run in list(_running_runs.values()):
            run.cancel_tree()
            if run.status != RunStatus.CATAGORY:
                run.finish(RunStatus.CANCELLED, "任务被取消")

    def bind_logger(self, logger: Logger):
        """将 loguru logger 绑定到当前任务"""
        return logger.bind(run_id=self.id)

    @classmethod
    def prepare(cls, description: str = None, parent_ids: List[str] = None):
        """生成一个新的任务上下文"""

        # 生成随机6位ID (大写字母和数字) 的运行时
        chars = string.ascii_uppercase + string.digits
        run_id = "".join(random.choices(chars, k=6))
        run = cls(id=run_id, parent_ids=to_iterable(parent_ids))
        run.description = description

        # 设置对 loguru 的监控
        def log_sink(message):
            record = message.record
            if record["extra"].get("run_id") == run_id:
                log_record = LogRecord(
                    level=record["level"].name.upper(),
                    message=record["message"],
                    time=record["time"],
                )
                run.log.append(log_record)

        # 添加日志处理器
        run._handler_id = logger.add(log_sink, filter=lambda record: "run_id" in record["extra"])

        # 添加到运行中任务列表
        _running_runs[run_id] = run

        # 如果有父任务, 记录父子关系
        if parent_ids:
            for parent_id in parent_ids:
                children = cache.get(f"runinfo.children.{parent_id}", [])
                if run_id not in children:
                    children.append(run_id)
                    cache.set(f"runinfo.children.{parent_id}", children)

        return run

    @classmethod
    def get(cls, run_id: str) -> "RunContext":
        # 优先从运行中任务获取
        if run_id in _running_runs:
            return _running_runs[run_id]

        # 从缓存加载
        run_json = cache.get(f"runinfo.{run_id}")
        if run_json:
            return cls.model_validate_json(run_json)
        return None

    @classmethod
    def list_all(cls) -> List["RunContext"]:
        # 缓存只是运行记录的来源之一, 绝不能让它拖垮调用方: 面板账号列表、
        # 保活历史等接口都会调这里, MongoDB 连不上时曾导致整个请求 30 秒
        # 后报 500 (前端一直转圈)。缓存不可用时只返回内存中的运行任务,
        # 调用方拿不到历史状态也应正常返回, 而不是报错。
        # 另外不要逐条查: 批量取回全部记录 (一次 find, 最多等一个 3 秒
        # 硬超时)。以前是 N+1——先 find_by_prefix 拿 keys, 再对每个 key
        # 逐个 find_one, N 条记录就串行累加成几分钟。
        contexts: List[RunContext] = []
        seen_ids = set()

        for run_id, ctx in _running_runs.items():
            contexts.append(ctx)
            seen_ids.add(run_id)

        try:
            records = cache.find_by_prefix_values("runinfo.")
        except Exception as e:
            logger.warning(f"读取运行记录缓存失败, 仅返回内存中的运行任务: {e}")
            return contexts

        stale_keys: List[str] = []
        stale_ids: set = set()
        kept_cached = 0
        for key, run_json in records.items():
            if key.startswith("runinfo.children."):
                continue

            run_id = key.replace("runinfo.", "")
            if run_id in seen_ids:
                continue

            if not run_json:
                continue

            try:
                ctx = cls.model_validate_json(run_json)
            except Exception as e:
                logger.warning(f"读取运行记录 {run_id} 失败, 已跳过: {e}")
                continue
            # 保留策略: 只保留最近 7 天的记录; 旧的删掉且不返回。
            if _is_stale_run(ctx):
                stale_keys.append(key)
                stale_ids.add(run_id)
                continue
            contexts.append(ctx)
            seen_ids.add(run_id)
            kept_cached += 1

        # 保留策略: 旧记录的父子关系键 (runinfo.children.{parent_id}) 随
        # 父记录一起删掉。只删 cache 集合里 runinfo. 前缀的键, 绝不碰
        # 配置 (配置在另一个集合, 由 MongoConfigSource 管理) 和其它缓存键。
        for parent_id in stale_ids:
            children_key = f"runinfo.children.{parent_id}"
            if children_key in records:
                stale_keys.append(children_key)

        # 批量删除旧记录, 失败也不影响返回 (下次取回时再试)。
        # 删前记录要删的数量, 删完记录剩余数量, 方便核对。
        if stale_keys:
            logger.info(
                f"清理过期运行记录: 将删除 {len(stale_keys)} 个键 "
                f"(运行记录 {len(stale_ids)} 条, 父子关系键 "
                f"{len(stale_keys) - len(stale_ids)} 个)。"
            )
            try:
                cache.delete_many(stale_keys)
                logger.info(
                    f"清理过期运行记录完成: 已删除 {len(stale_keys)} 个键, "
                    f"本次取回保留 {kept_cached} 条运行记录。"
                )
            except Exception as e:
                logger.warning(f"清理过期运行记录失败, 已跳过: {e}")

        return contexts

    @classmethod
    def list_running(cls) -> List["RunContext"]:
        # 只返回内存中的运行任务, 不碰缓存: 轮询新任务是否出现时用它,
        # 避免每次轮询都查一次 MongoDB (每次最多等一个 3 秒硬超时,
        # 30 次轮询就累加成几十秒)。新任务一创建就在 _running_runs
        # 里, 跑完才会被移除并写入缓存。
        return list(_running_runs.values())

    def get_parents(self):
        """获取所有父任务"""
        parents = []
        for parent_id in self.parent_ids:
            parent = RunContext.get(parent_id)
            if parent:
                parents.append(parent)
        return parents

    def get_children(self):
        """获取所有子任务"""
        children = []
        child_ids = cache.get(f"runinfo.children.{self.id}", [])
        for child_id in child_ids:
            child = RunContext.get(child_id)
            if child:
                children.append(child)
        return children

    def yield_logs(self, reverse: bool = False, include_children: bool = False):
        """按时间顺序产出日志记录"""
        logs = self.log.copy()

        if include_children:
            for child in self.get_children():
                logs.extend(child.log)

        # 确保所有日志都有时间戳
        for log in logs:
            if log.time is None:
                log.time = _now()
            else:
                log.time = _normalize_datetime(log.time)

        # 按时间排序
        logs.sort(key=lambda x: _normalize_datetime(x.time), reverse=reverse)
        yield from logs

    def log_sink(self, message):
        record = message.record
        if record["extra"].get("run_id") == self.id:
            log_record = LogRecord(
                level=record["level"].name.upper(),
                message=Text(record["message"]).plain,
                time=_normalize_datetime(record["time"]),
            )
            self.log.append(log_record)

    @classmethod
    def run(cls, func: Callable, description: str = None, parent_ids: List[str] = None):
        async def runner():
            ctx = RunContext.prepare(
                description=description or func.__name__,
                parent_ids=parent_ids,
            )
            task = asyncio.create_task(func(ctx))
            ctx._cancel = task.cancel
            try:
                return await task
            except asyncio.CancelledError:
                ctx.finish(RunStatus.CANCELLED, "任务被取消")
                raise
            except Exception as e:
                ctx.finish(RunStatus.ERROR, f"任务发生错误")
                raise

        return runner()

    def get_running_children(self):
        """获取所有正在运行的子任务"""
        children = []
        child_ids = cache.get(f"runinfo.children.{self.id}", [])
        for child_id in child_ids:
            if child_id in _running_runs:
                children.append(_running_runs[child_id])
        return children

    def cancel_tree(self):
        """取消当前任务及其所有运行中的子任务"""
        # 先取消所有子任务
        for child in self.get_running_children():
            if child._cancel:
                child._cancel()

        # 取消自身任务
        if self._cancel:
            self._cancel()

    @classmethod
    def get_or_create(
        cls,
        run_id: str = None,
        description: str = None,
        parent_ids: List[str] = None,
        status: RunStatus = RunStatus.CATAGORY,
    ):
        """获取现有任务或创建新任务"""

        if run_id:
            existing = cls.get(run_id)
            if existing:
                return existing
        ctx = cls.prepare(description=description, parent_ids=parent_ids)
        if status:
            ctx.set(status)
        return ctx
