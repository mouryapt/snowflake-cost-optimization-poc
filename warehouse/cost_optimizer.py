"""Snowflake warehouse cost optimisation: sizing, credits, auto-suspend, recommendations."""
from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import List, Optional


class WarehouseSize(Enum):
    X_SMALL = "X-SMALL"
    SMALL = "SMALL"
    MEDIUM = "MEDIUM"
    LARGE = "LARGE"
    X_LARGE = "X-LARGE"
    TWO_X_LARGE = "2X-LARGE"


CREDITS_PER_HOUR = {
    WarehouseSize.X_SMALL: 1.0,
    WarehouseSize.SMALL: 2.0,
    WarehouseSize.MEDIUM: 4.0,
    WarehouseSize.LARGE: 8.0,
    WarehouseSize.X_LARGE: 16.0,
    WarehouseSize.TWO_X_LARGE: 32.0,
}


class SuspendPolicy(Enum):
    AGGRESSIVE = "aggressive"
    STANDARD = "standard"
    RELAXED = "relaxed"
    DISABLED = "disabled"


SUSPEND_SECONDS = {
    SuspendPolicy.AGGRESSIVE: 60,
    SuspendPolicy.STANDARD: 300,
    SuspendPolicy.RELAXED: 600,
    SuspendPolicy.DISABLED: 0,
}


class WorkloadType(Enum):
    INTERACTIVE = "interactive"
    BATCH = "batch"
    MIXED = "mixed"
    REPORTING = "reporting"


class OptimizationStatus(Enum):
    OPTIMAL = "optimal"
    OVER_PROVISIONED = "over_provisioned"
    UNDER_PROVISIONED = "under_provisioned"
    REVIEW_REQUIRED = "review_required"


@dataclass
class QueryExecution:
    query_id: str
    execution_seconds: float
    queued_seconds: float
    bytes_scanned: int
    rows_produced: int
    warehouse_size: WarehouseSize
    executed_at: datetime

    @property
    def total_seconds(self) -> float:
        return self.execution_seconds + self.queued_seconds

    @property
    def was_queued(self) -> bool:
        return self.queued_seconds > 0

    @property
    def queue_ratio(self) -> float:
        if self.total_seconds == 0:
            return 0.0
        return self.queued_seconds / self.total_seconds

    @property
    def bytes_scanned_gb(self) -> float:
        return self.bytes_scanned / (1024 ** 3)

    @property
    def is_slow(self) -> bool:
        return self.execution_seconds > 300

    @property
    def credits_consumed(self) -> float:
        hours = self.execution_seconds / 3600
        return CREDITS_PER_HOUR[self.warehouse_size] * hours


@dataclass
class WarehouseConfig:
    warehouse_name: str
    current_size: WarehouseSize
    suspend_policy: SuspendPolicy
    workload_type: WorkloadType
    max_cluster_count: int = 1
    auto_resume: bool = True

    @property
    def credits_per_hour(self) -> float:
        return CREDITS_PER_HOUR[self.current_size]

    @property
    def suspend_after_seconds(self) -> int:
        return SUSPEND_SECONDS[self.suspend_policy]

    @property
    def is_multi_cluster(self) -> bool:
        return self.max_cluster_count > 1

    @property
    def is_auto_suspend_enabled(self) -> bool:
        return self.suspend_policy != SuspendPolicy.DISABLED

    @property
    def is_oversized_for_reporting(self) -> bool:
        return (
            self.workload_type == WorkloadType.REPORTING
            and self.current_size in (WarehouseSize.LARGE, WarehouseSize.X_LARGE, WarehouseSize.TWO_X_LARGE)
        )


@dataclass
class CreditUsagePeriod:
    period_start: datetime
    period_end: datetime
    warehouse_name: str
    credits_used: float
    cost_per_credit_usd: float = 3.0

    @property
    def duration_hours(self) -> float:
        delta = self.period_end - self.period_start
        return delta.total_seconds() / 3600

    @property
    def cost_usd(self) -> float:
        return self.credits_used * self.cost_per_credit_usd

    @property
    def average_credits_per_hour(self) -> float:
        if self.duration_hours == 0:
            return 0.0
        return self.credits_used / self.duration_hours

    @property
    def is_high_cost_period(self) -> bool:
        return self.cost_usd > 100.0


@dataclass
class OptimizationRecommendation:
    warehouse_name: str
    current_size: WarehouseSize
    recommended_size: WarehouseSize
    recommended_policy: SuspendPolicy
    estimated_saving_pct: float
    reason: str

    @property
    def is_downsize(self) -> bool:
        return CREDITS_PER_HOUR[self.recommended_size] < CREDITS_PER_HOUR[self.current_size]

    @property
    def is_upsize(self) -> bool:
        return CREDITS_PER_HOUR[self.recommended_size] > CREDITS_PER_HOUR[self.current_size]

    @property
    def is_no_size_change(self) -> bool:
        return self.current_size == self.recommended_size

    @property
    def credit_delta_per_hour(self) -> float:
        return CREDITS_PER_HOUR[self.recommended_size] - CREDITS_PER_HOUR[self.current_size]


@dataclass
class SnowflakeWarehouseOptimizer:
    optimizer_id: str
    _warehouses: dict = field(default_factory=dict)
    _query_history: list = field(default_factory=list)
    _credit_usage: list = field(default_factory=list)

    def register_warehouse(self, config: WarehouseConfig) -> None:
        if config.warehouse_name in self._warehouses:
            raise ValueError(f"Duplicate warehouse: {config.warehouse_name}")
        self._warehouses[config.warehouse_name] = config

    def get_warehouse(self, name: str) -> Optional[WarehouseConfig]:
        return self._warehouses.get(name)

    def record_query(self, execution: QueryExecution) -> None:
        self._query_history.append(execution)

    def record_credit_usage(self, period: CreditUsagePeriod) -> None:
        self._credit_usage.append(period)

    @property
    def warehouse_names(self) -> List[str]:
        return list(self._warehouses.keys())

    def total_credits_used(self, warehouse_name: Optional[str] = None) -> float:
        periods = self._credit_usage
        if warehouse_name:
            periods = [p for p in periods if p.warehouse_name == warehouse_name]
        return sum(p.credits_used for p in periods)

    def total_cost_usd(self, warehouse_name: Optional[str] = None) -> float:
        periods = self._credit_usage
        if warehouse_name:
            periods = [p for p in periods if p.warehouse_name == warehouse_name]
        return sum(p.cost_usd for p in periods)

    def average_query_execution_seconds(self) -> float:
        if not self._query_history:
            return 0.0
        return sum(q.execution_seconds for q in self._query_history) / len(self._query_history)

    def queue_ratio_overall(self) -> float:
        if not self._query_history:
            return 0.0
        return sum(q.queue_ratio for q in self._query_history) / len(self._query_history)

    def slow_query_count(self) -> int:
        return sum(1 for q in self._query_history if q.is_slow)

    def assess_warehouse_status(self, warehouse_name: str) -> OptimizationStatus:
        config = self._warehouses.get(warehouse_name)
        if not config:
            return OptimizationStatus.REVIEW_REQUIRED
        queue_ratio = self.queue_ratio_overall()
        avg_exec = self.average_query_execution_seconds()
        if queue_ratio > 0.3:
            return OptimizationStatus.UNDER_PROVISIONED
        if config.is_oversized_for_reporting:
            return OptimizationStatus.OVER_PROVISIONED
        if avg_exec < 5 and config.current_size in (WarehouseSize.LARGE, WarehouseSize.X_LARGE):
            return OptimizationStatus.OVER_PROVISIONED
        return OptimizationStatus.OPTIMAL

    def generate_recommendation(self, warehouse_name: str) -> OptimizationRecommendation:
        config = self._warehouses[warehouse_name]
        status = self.assess_warehouse_status(warehouse_name)
        queue_ratio = self.queue_ratio_overall()
        sizes = list(WarehouseSize)
        idx = sizes.index(config.current_size)
        if status == OptimizationStatus.OVER_PROVISIONED:
            rec_size = sizes[max(0, idx - 1)]
            saving = (1 - CREDITS_PER_HOUR[rec_size] / CREDITS_PER_HOUR[config.current_size]) * 100
            return OptimizationRecommendation(
                warehouse_name=warehouse_name,
                current_size=config.current_size,
                recommended_size=rec_size,
                recommended_policy=SuspendPolicy.AGGRESSIVE,
                estimated_saving_pct=round(saving, 1),
                reason="Warehouse over-provisioned for workload -- downsize to reduce credits",
            )
        if status == OptimizationStatus.UNDER_PROVISIONED:
            rec_size = sizes[min(len(sizes) - 1, idx + 1)]
            return OptimizationRecommendation(
                warehouse_name=warehouse_name,
                current_size=config.current_size,
                recommended_size=rec_size,
                recommended_policy=SuspendPolicy.STANDARD,
                estimated_saving_pct=0.0,
                reason=f"High queue ratio ({queue_ratio:.1%}) -- upsize to reduce queuing",
            )
        return OptimizationRecommendation(
            warehouse_name=warehouse_name,
            current_size=config.current_size,
            recommended_size=config.current_size,
            recommended_policy=SuspendPolicy.AGGRESSIVE,
            estimated_saving_pct=0.0,
            reason="Warehouse sizing is optimal -- enable aggressive auto-suspend",
        )

    @property
    def summary(self) -> dict:
        return {
            "total_warehouses": len(self._warehouses),
            "total_credits_used": round(self.total_credits_used(), 2),
            "total_cost_usd": round(self.total_cost_usd(), 2),
            "query_count": len(self._query_history),
            "average_execution_seconds": round(self.average_query_execution_seconds(), 2),
            "slow_queries": self.slow_query_count(),
        }
