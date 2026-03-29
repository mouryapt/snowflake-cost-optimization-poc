"""Snowflake incremental load strategies: watermark tracking, deduplication, batch optimisation."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import List, Optional


class LoadStrategy(Enum):
    APPEND = "append"
    MERGE = "merge"
    OVERWRITE = "overwrite"
    UPSERT = "upsert"


class LoadStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


class DeduplicationStrategy(Enum):
    ROW_HASH = "row_hash"
    NATURAL_KEY = "natural_key"
    TIMESTAMP_LATEST = "timestamp_latest"
    NONE = "none"


class SourceSystem(Enum):
    S3 = "s3"
    AZURE_BLOB = "azure_blob"
    GCS = "gcs"
    FIVETRAN = "fivetran"
    INFORMATICA = "informatica"
    DIRECT_DB = "direct_db"


@dataclass
class WatermarkConfig:
    table_name: str
    watermark_column: str
    last_watermark: Optional[datetime]
    batch_size_rows: int = 100_000

    @property
    def has_watermark(self) -> bool:
        return self.last_watermark is not None

    @property
    def is_large_batch(self) -> bool:
        return self.batch_size_rows >= 500_000

    @property
    def is_small_batch(self) -> bool:
        return self.batch_size_rows < 10_000

    def advance(self, new_watermark: datetime) -> None:
        if self.last_watermark is not None and new_watermark <= self.last_watermark:
            raise ValueError(
                f"New watermark {new_watermark} must be greater than current {self.last_watermark}"
            )
        self.last_watermark = new_watermark


@dataclass
class LoadExecution:
    execution_id: str
    table_name: str
    strategy: LoadStrategy
    source_system: SourceSystem
    deduplication: DeduplicationStrategy
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    rows_read: int = 0
    rows_loaded: int = 0
    rows_deduplicated: int = 0
    status: LoadStatus = LoadStatus.PENDING
    error_message: Optional[str] = None

    def start(self) -> None:
        self.status = LoadStatus.RUNNING
        self.started_at = datetime.utcnow()

    def complete(self, rows_read: int, rows_loaded: int, rows_deduplicated: int = 0) -> None:
        if self.status != LoadStatus.RUNNING:
            raise ValueError("Can only complete a RUNNING execution")
        self.rows_read = rows_read
        self.rows_loaded = rows_loaded
        self.rows_deduplicated = rows_deduplicated
        self.status = LoadStatus.SUCCESS
        self.completed_at = datetime.utcnow()

    def fail(self, error_message: str) -> None:
        self.status = LoadStatus.FAILED
        self.error_message = error_message
        self.completed_at = datetime.utcnow()

    def skip(self) -> None:
        self.status = LoadStatus.SKIPPED

    @property
    def is_success(self) -> bool:
        return self.status == LoadStatus.SUCCESS

    @property
    def is_failed(self) -> bool:
        return self.status == LoadStatus.FAILED

    @property
    def is_complete(self) -> bool:
        return self.status in (LoadStatus.SUCCESS, LoadStatus.FAILED, LoadStatus.SKIPPED)

    @property
    def deduplication_rate(self) -> float:
        if self.rows_read == 0:
            return 0.0
        return self.rows_deduplicated / self.rows_read

    @property
    def load_rate(self) -> float:
        if self.rows_read == 0:
            return 0.0
        return self.rows_loaded / self.rows_read

    @property
    def duration_seconds(self) -> Optional[float]:
        if self.started_at is None or self.completed_at is None:
            return None
        return (self.completed_at - self.started_at).total_seconds()

    @property
    def is_merge_strategy(self) -> bool:
        return self.strategy == LoadStrategy.MERGE

    @property
    def is_append_strategy(self) -> bool:
        return self.strategy == LoadStrategy.APPEND

    @property
    def uses_natural_key_dedup(self) -> bool:
        return self.deduplication == DeduplicationStrategy.NATURAL_KEY

    @property
    def is_from_cloud_storage(self) -> bool:
        return self.source_system in (SourceSystem.S3, SourceSystem.AZURE_BLOB, SourceSystem.GCS)


@dataclass
class IncrementalPipeline:
    pipeline_id: str
    target_table: str
    strategy: LoadStrategy
    source_system: SourceSystem
    deduplication: DeduplicationStrategy
    watermark_config: Optional[WatermarkConfig] = None
    _executions: list = field(default_factory=list)

    def add_execution(self, execution: LoadExecution) -> None:
        if any(e.execution_id == execution.execution_id for e in self._executions):
            raise ValueError(f"Duplicate execution_id: {execution.execution_id}")
        self._executions.append(execution)

    def get_execution(self, execution_id: str) -> Optional[LoadExecution]:
        return next((e for e in self._executions if e.execution_id == execution_id), None)

    @property
    def execution_count(self) -> int:
        return len(self._executions)

    @property
    def successful_executions(self) -> List[LoadExecution]:
        return [e for e in self._executions if e.is_success]

    @property
    def failed_executions(self) -> List[LoadExecution]:
        return [e for e in self._executions if e.is_failed]

    @property
    def success_rate(self) -> float:
        if not self._executions:
            return 0.0
        return len(self.successful_executions) / len(self._executions)

    @property
    def total_rows_loaded(self) -> int:
        return sum(e.rows_loaded for e in self.successful_executions)

    @property
    def total_rows_deduplicated(self) -> int:
        return sum(e.rows_deduplicated for e in self.successful_executions)

    @property
    def average_deduplication_rate(self) -> float:
        execs = self.successful_executions
        if not execs:
            return 0.0
        return sum(e.deduplication_rate for e in execs) / len(execs)

    @property
    def has_watermark(self) -> bool:
        return self.watermark_config is not None and self.watermark_config.has_watermark

    @property
    def is_merge_pipeline(self) -> bool:
        return self.strategy == LoadStrategy.MERGE

    @property
    def is_append_pipeline(self) -> bool:
        return self.strategy == LoadStrategy.APPEND

    @property
    def last_execution(self) -> Optional[LoadExecution]:
        if not self._executions:
            return None
        return self._executions[-1]


@dataclass
class PipelineOrchestrator:
    orchestrator_id: str
    _pipelines: dict = field(default_factory=dict)

    def register_pipeline(self, pipeline: IncrementalPipeline) -> None:
        if pipeline.pipeline_id in self._pipelines:
            raise ValueError(f"Duplicate pipeline_id: {pipeline.pipeline_id}")
        self._pipelines[pipeline.pipeline_id] = pipeline

    def get_pipeline(self, pipeline_id: str) -> Optional[IncrementalPipeline]:
        return self._pipelines.get(pipeline_id)

    @property
    def pipeline_count(self) -> int:
        return len(self._pipelines)

    def get_pipelines_by_strategy(self, strategy: LoadStrategy) -> List[IncrementalPipeline]:
        return [p for p in self._pipelines.values() if p.strategy == strategy]

    def get_pipelines_by_source(self, source: SourceSystem) -> List[IncrementalPipeline]:
        return [p for p in self._pipelines.values() if p.source_system == source]

    def get_merge_pipelines(self) -> List[IncrementalPipeline]:
        return self.get_pipelines_by_strategy(LoadStrategy.MERGE)

    def get_append_pipelines(self) -> List[IncrementalPipeline]:
        return self.get_pipelines_by_strategy(LoadStrategy.APPEND)

    def overall_success_rate(self) -> float:
        pipelines = list(self._pipelines.values())
        if not pipelines:
            return 0.0
        return sum(p.success_rate for p in pipelines) / len(pipelines)

    def total_rows_loaded(self) -> int:
        return sum(p.total_rows_loaded for p in self._pipelines.values())

    def pipelines_with_watermark(self) -> List[IncrementalPipeline]:
        return [p for p in self._pipelines.values() if p.has_watermark]

    @property
    def summary(self) -> dict:
        return {
            "total_pipelines": self.pipeline_count,
            "merge_pipelines": len(self.get_merge_pipelines()),
            "append_pipelines": len(self.get_append_pipelines()),
            "total_rows_loaded": self.total_rows_loaded(),
            "overall_success_rate": round(self.overall_success_rate(), 3),
            "watermark_enabled_pipelines": len(self.pipelines_with_watermark()),
        }
