"""45 tests for pipelines/incremental_loader.py"""
import pytest
from datetime import datetime, timedelta
from pipelines.incremental_loader import (
    LoadStrategy, LoadStatus, DeduplicationStrategy, SourceSystem,
    WatermarkConfig, LoadExecution, IncrementalPipeline, PipelineOrchestrator,
)

T0 = datetime(2024, 1, 1, 0, 0, 0)
T1 = datetime(2024, 1, 1, 1, 0, 0)
T2 = datetime(2024, 1, 1, 2, 0, 0)


def make_wm(last=T0, batch=100_000):
    return WatermarkConfig(
        table_name="orders", watermark_column="updated_at",
        last_watermark=last, batch_size_rows=batch,
    )


def make_exec(eid="e1", table="orders",
              strategy=LoadStrategy.MERGE,
              source=SourceSystem.S3,
              dedup=DeduplicationStrategy.NATURAL_KEY):
    return LoadExecution(
        execution_id=eid, table_name=table,
        strategy=strategy, source_system=source,
        deduplication=dedup,
    )


def make_pipeline(pid="p1", strategy=LoadStrategy.MERGE,
                  source=SourceSystem.S3,
                  dedup=DeduplicationStrategy.NATURAL_KEY,
                  wm=None):
    return IncrementalPipeline(
        pipeline_id=pid, target_table="orders",
        strategy=strategy, source_system=source,
        deduplication=dedup, watermark_config=wm,
    )


def make_orchestrator():
    return PipelineOrchestrator(orchestrator_id="orch1")


# ── WatermarkConfig ───────────────────────────────────────────────────────────

def test_wm_has_watermark_true():
    assert make_wm(last=T0).has_watermark is True


def test_wm_has_watermark_false():
    wm = WatermarkConfig("t", "col", last_watermark=None)
    assert wm.has_watermark is False


def test_wm_is_large_batch_true():
    assert make_wm(batch=500_000).is_large_batch is True


def test_wm_is_large_batch_false():
    assert make_wm(batch=100_000).is_large_batch is False


def test_wm_is_small_batch_true():
    assert make_wm(batch=5_000).is_small_batch is True


def test_wm_is_small_batch_false():
    assert make_wm(batch=10_000).is_small_batch is False


def test_wm_advance_valid():
    wm = make_wm(last=T0)
    wm.advance(T1)
    assert wm.last_watermark == T1


def test_wm_advance_invalid_equal_raises():
    wm = make_wm(last=T1)
    with pytest.raises(ValueError):
        wm.advance(T1)


def test_wm_advance_invalid_earlier_raises():
    wm = make_wm(last=T1)
    with pytest.raises(ValueError):
        wm.advance(T0)


def test_wm_advance_from_none_allowed():
    wm = WatermarkConfig("t", "col", last_watermark=None)
    wm.advance(T0)
    assert wm.last_watermark == T0


# ── LoadExecution ─────────────────────────────────────────────────────────────

def test_exec_initial_status_pending():
    e = make_exec()
    assert e.status == LoadStatus.PENDING


def test_exec_start_sets_running():
    e = make_exec()
    e.start()
    assert e.status == LoadStatus.RUNNING
    assert e.started_at is not None


def test_exec_complete_sets_success():
    e = make_exec()
    e.start()
    e.complete(rows_read=1000, rows_loaded=900, rows_deduplicated=100)
    assert e.is_success
    assert e.rows_read == 1000
    assert e.rows_loaded == 900
    assert e.rows_deduplicated == 100


def test_exec_complete_raises_if_not_running():
    e = make_exec()
    with pytest.raises(ValueError):
        e.complete(rows_read=100, rows_loaded=100)


def test_exec_fail_sets_failed():
    e = make_exec()
    e.start()
    e.fail("connection error")
    assert e.is_failed
    assert e.error_message == "connection error"


def test_exec_skip_sets_skipped():
    e = make_exec()
    e.skip()
    assert e.status == LoadStatus.SKIPPED


def test_exec_is_complete_success():
    e = make_exec()
    e.start()
    e.complete(100, 100)
    assert e.is_complete is True


def test_exec_is_complete_pending_false():
    e = make_exec()
    assert e.is_complete is False


def test_exec_deduplication_rate():
    e = make_exec()
    e.start()
    e.complete(rows_read=1000, rows_loaded=800, rows_deduplicated=200)
    assert abs(e.deduplication_rate - 0.2) < 1e-9


def test_exec_deduplication_rate_zero_reads():
    e = make_exec()
    assert e.deduplication_rate == 0.0


def test_exec_load_rate():
    e = make_exec()
    e.start()
    e.complete(rows_read=1000, rows_loaded=800)
    assert abs(e.load_rate - 0.8) < 1e-9


def test_exec_load_rate_zero_reads():
    e = make_exec()
    assert e.load_rate == 0.0


def test_exec_duration_seconds():
    e = make_exec()
    e.start()
    e.complete(100, 100)
    assert e.duration_seconds is not None
    assert e.duration_seconds >= 0.0


def test_exec_duration_seconds_none_before_start():
    e = make_exec()
    assert e.duration_seconds is None


def test_exec_is_merge_strategy():
    e = make_exec(strategy=LoadStrategy.MERGE)
    assert e.is_merge_strategy is True


def test_exec_is_append_strategy():
    e = make_exec(strategy=LoadStrategy.APPEND)
    assert e.is_append_strategy is True


def test_exec_is_merge_strategy_false():
    e = make_exec(strategy=LoadStrategy.APPEND)
    assert e.is_merge_strategy is False


def test_exec_uses_natural_key_dedup():
    e = make_exec(dedup=DeduplicationStrategy.NATURAL_KEY)
    assert e.uses_natural_key_dedup is True


def test_exec_is_from_cloud_storage_s3():
    e = make_exec(source=SourceSystem.S3)
    assert e.is_from_cloud_storage is True


def test_exec_is_from_cloud_storage_fivetran_false():
    e = make_exec(source=SourceSystem.FIVETRAN)
    assert e.is_from_cloud_storage is False


# ── IncrementalPipeline ───────────────────────────────────────────────────────

def _completed_exec(eid, rows_read=1000, rows_loaded=900, rows_dedup=100):
    e = make_exec(eid=eid)
    e.start()
    e.complete(rows_read, rows_loaded, rows_dedup)
    return e


def test_pipeline_add_execution():
    p = make_pipeline()
    p.add_execution(make_exec("e1"))
    assert p.execution_count == 1


def test_pipeline_add_duplicate_raises():
    p = make_pipeline()
    p.add_execution(make_exec("e1"))
    with pytest.raises(ValueError):
        p.add_execution(make_exec("e1"))


def test_pipeline_get_execution():
    p = make_pipeline()
    e = make_exec("e1")
    p.add_execution(e)
    assert p.get_execution("e1") is e


def test_pipeline_get_execution_missing():
    p = make_pipeline()
    assert p.get_execution("GHOST") is None


def test_pipeline_successful_executions():
    p = make_pipeline()
    p.add_execution(_completed_exec("e1"))
    e2 = make_exec("e2")
    e2.start(); e2.fail("err")
    p.add_execution(e2)
    assert len(p.successful_executions) == 1


def test_pipeline_failed_executions():
    p = make_pipeline()
    e = make_exec("e1"); e.start(); e.fail("err")
    p.add_execution(e)
    assert len(p.failed_executions) == 1


def test_pipeline_success_rate():
    p = make_pipeline()
    p.add_execution(_completed_exec("e1"))
    e2 = make_exec("e2"); e2.start(); e2.fail("x")
    p.add_execution(e2)
    assert abs(p.success_rate - 0.5) < 1e-9


def test_pipeline_success_rate_empty():
    p = make_pipeline()
    assert p.success_rate == 0.0


def test_pipeline_total_rows_loaded():
    p = make_pipeline()
    p.add_execution(_completed_exec("e1", rows_loaded=900))
    p.add_execution(_completed_exec("e2", rows_loaded=800))
    assert p.total_rows_loaded == 1700


def test_pipeline_total_rows_deduplicated():
    p = make_pipeline()
    p.add_execution(_completed_exec("e1", rows_dedup=100))
    p.add_execution(_completed_exec("e2", rows_dedup=200))
    assert p.total_rows_deduplicated == 300


def test_pipeline_average_deduplication_rate():
    p = make_pipeline()
    p.add_execution(_completed_exec("e1", rows_read=1000, rows_loaded=800, rows_dedup=200))
    assert abs(p.average_deduplication_rate - 0.2) < 1e-9


def test_pipeline_average_deduplication_rate_empty():
    p = make_pipeline()
    assert p.average_deduplication_rate == 0.0


def test_pipeline_has_watermark_true():
    wm = make_wm(last=T0)
    p = make_pipeline(wm=wm)
    assert p.has_watermark is True


def test_pipeline_has_watermark_false_no_wm():
    p = make_pipeline()
    assert p.has_watermark is False


def test_pipeline_is_merge_pipeline():
    p = make_pipeline(strategy=LoadStrategy.MERGE)
    assert p.is_merge_pipeline is True


def test_pipeline_is_append_pipeline():
    p = make_pipeline(strategy=LoadStrategy.APPEND)
    assert p.is_append_pipeline is True


def test_pipeline_last_execution():
    p = make_pipeline()
    p.add_execution(make_exec("e1"))
    e2 = make_exec("e2")
    p.add_execution(e2)
    assert p.last_execution is e2


def test_pipeline_last_execution_empty():
    p = make_pipeline()
    assert p.last_execution is None


# ── PipelineOrchestrator ──────────────────────────────────────────────────────

def test_orch_register_and_get():
    orch = make_orchestrator()
    p = make_pipeline("p1")
    orch.register_pipeline(p)
    assert orch.get_pipeline("p1") is p


def test_orch_duplicate_raises():
    orch = make_orchestrator()
    orch.register_pipeline(make_pipeline("p1"))
    with pytest.raises(ValueError):
        orch.register_pipeline(make_pipeline("p1"))


def test_orch_get_missing_returns_none():
    orch = make_orchestrator()
    assert orch.get_pipeline("GHOST") is None


def test_orch_pipeline_count():
    orch = make_orchestrator()
    orch.register_pipeline(make_pipeline("p1"))
    orch.register_pipeline(make_pipeline("p2"))
    assert orch.pipeline_count == 2


def test_orch_get_pipelines_by_strategy():
    orch = make_orchestrator()
    orch.register_pipeline(make_pipeline("p1", strategy=LoadStrategy.MERGE))
    orch.register_pipeline(make_pipeline("p2", strategy=LoadStrategy.APPEND))
    result = orch.get_pipelines_by_strategy(LoadStrategy.MERGE)
    assert len(result) == 1
    assert result[0].pipeline_id == "p1"


def test_orch_get_pipelines_by_source():
    orch = make_orchestrator()
    orch.register_pipeline(make_pipeline("p1", source=SourceSystem.S3))
    orch.register_pipeline(make_pipeline("p2", source=SourceSystem.GCS))
    result = orch.get_pipelines_by_source(SourceSystem.S3)
    assert len(result) == 1


def test_orch_get_merge_pipelines():
    orch = make_orchestrator()
    orch.register_pipeline(make_pipeline("p1", strategy=LoadStrategy.MERGE))
    orch.register_pipeline(make_pipeline("p2", strategy=LoadStrategy.APPEND))
    assert len(orch.get_merge_pipelines()) == 1


def test_orch_get_append_pipelines():
    orch = make_orchestrator()
    orch.register_pipeline(make_pipeline("p1", strategy=LoadStrategy.APPEND))
    assert len(orch.get_append_pipelines()) == 1


def test_orch_overall_success_rate():
    orch = make_orchestrator()
    p = make_pipeline("p1")
    p.add_execution(_completed_exec("e1"))
    orch.register_pipeline(p)
    assert abs(orch.overall_success_rate() - 1.0) < 1e-9


def test_orch_overall_success_rate_empty():
    orch = make_orchestrator()
    assert orch.overall_success_rate() == 0.0


def test_orch_total_rows_loaded():
    orch = make_orchestrator()
    p = make_pipeline("p1")
    p.add_execution(_completed_exec("e1", rows_loaded=500))
    orch.register_pipeline(p)
    assert orch.total_rows_loaded() == 500


def test_orch_pipelines_with_watermark():
    orch = make_orchestrator()
    orch.register_pipeline(make_pipeline("p1", wm=make_wm()))
    orch.register_pipeline(make_pipeline("p2"))
    result = orch.pipelines_with_watermark()
    assert len(result) == 1
    assert result[0].pipeline_id == "p1"


def test_orch_summary_keys():
    orch = make_orchestrator()
    s = orch.summary
    for key in ("total_pipelines", "merge_pipelines", "append_pipelines",
                "total_rows_loaded", "overall_success_rate", "watermark_enabled_pipelines"):
        assert key in s
