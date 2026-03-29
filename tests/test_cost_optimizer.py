"""45 tests for warehouse/cost_optimizer.py"""
import pytest
from datetime import datetime
from warehouse.cost_optimizer import (
    WarehouseSize, SuspendPolicy, WorkloadType, OptimizationStatus,
    CREDITS_PER_HOUR, SUSPEND_SECONDS,
    QueryExecution, WarehouseConfig, CreditUsagePeriod,
    OptimizationRecommendation, SnowflakeWarehouseOptimizer,
)

T0 = datetime(2024, 1, 1, 0, 0, 0)
T1 = datetime(2024, 1, 1, 1, 0, 0)  # +1 hour


def make_query(exec_s=10.0, queue_s=0.0, bytes_scanned=1024**3, rows=100,
               size=WarehouseSize.SMALL, ts=T0):
    return QueryExecution(
        query_id="q1", execution_seconds=exec_s, queued_seconds=queue_s,
        bytes_scanned=bytes_scanned, rows_produced=rows,
        warehouse_size=size, executed_at=ts,
    )


def make_wh(name="WH1", size=WarehouseSize.MEDIUM,
            policy=SuspendPolicy.STANDARD, wl=WorkloadType.BATCH,
            clusters=1):
    return WarehouseConfig(
        warehouse_name=name, current_size=size,
        suspend_policy=policy, workload_type=wl,
        max_cluster_count=clusters,
    )


def make_period(wh="WH1", credits=10.0, start=T0, end=T1, cost_per=3.0):
    return CreditUsagePeriod(
        period_start=start, period_end=end,
        warehouse_name=wh, credits_used=credits,
        cost_per_credit_usd=cost_per,
    )


def make_optimizer():
    return SnowflakeWarehouseOptimizer(optimizer_id="opt1")


# ── QueryExecution ────────────────────────────────────────────────────────────

def test_query_total_seconds():
    q = make_query(exec_s=30.0, queue_s=10.0)
    assert q.total_seconds == 40.0


def test_query_was_queued_true():
    assert make_query(queue_s=5.0).was_queued is True


def test_query_was_queued_false():
    assert make_query(queue_s=0.0).was_queued is False


def test_query_queue_ratio():
    q = make_query(exec_s=30.0, queue_s=10.0)
    assert abs(q.queue_ratio - 0.25) < 1e-9


def test_query_queue_ratio_zero_total():
    q = make_query(exec_s=0.0, queue_s=0.0)
    assert q.queue_ratio == 0.0


def test_query_bytes_scanned_gb():
    q = make_query(bytes_scanned=2 * 1024 ** 3)
    assert abs(q.bytes_scanned_gb - 2.0) < 1e-9


def test_query_is_slow_true():
    assert make_query(exec_s=301.0).is_slow is True


def test_query_is_slow_false():
    assert make_query(exec_s=300.0).is_slow is False


def test_query_credits_consumed_small():
    # SMALL = 2 credits/hr; 3600s exec = 1 hr => 2 credits
    q = make_query(exec_s=3600.0, size=WarehouseSize.SMALL)
    assert abs(q.credits_consumed - 2.0) < 1e-9


def test_query_credits_consumed_large():
    # LARGE = 8 credits/hr; 1800s = 0.5 hr => 4 credits
    q = make_query(exec_s=1800.0, size=WarehouseSize.LARGE)
    assert abs(q.credits_consumed - 4.0) < 1e-9


# ── WarehouseConfig ───────────────────────────────────────────────────────────

def test_wh_credits_per_hour_medium():
    wh = make_wh(size=WarehouseSize.MEDIUM)
    assert wh.credits_per_hour == 4.0


def test_wh_credits_per_hour_xsmall():
    wh = make_wh(size=WarehouseSize.X_SMALL)
    assert wh.credits_per_hour == 1.0


def test_wh_suspend_after_seconds_aggressive():
    wh = make_wh(policy=SuspendPolicy.AGGRESSIVE)
    assert wh.suspend_after_seconds == 60


def test_wh_suspend_after_seconds_standard():
    wh = make_wh(policy=SuspendPolicy.STANDARD)
    assert wh.suspend_after_seconds == 300


def test_wh_suspend_after_seconds_disabled():
    wh = make_wh(policy=SuspendPolicy.DISABLED)
    assert wh.suspend_after_seconds == 0


def test_wh_is_multi_cluster_true():
    wh = make_wh(clusters=3)
    assert wh.is_multi_cluster is True


def test_wh_is_multi_cluster_false():
    wh = make_wh(clusters=1)
    assert wh.is_multi_cluster is False


def test_wh_is_auto_suspend_enabled_true():
    wh = make_wh(policy=SuspendPolicy.RELAXED)
    assert wh.is_auto_suspend_enabled is True


def test_wh_is_auto_suspend_enabled_disabled():
    wh = make_wh(policy=SuspendPolicy.DISABLED)
    assert wh.is_auto_suspend_enabled is False


def test_wh_is_oversized_for_reporting_true():
    wh = make_wh(size=WarehouseSize.LARGE, wl=WorkloadType.REPORTING)
    assert wh.is_oversized_for_reporting is True


def test_wh_is_oversized_for_reporting_false_small():
    wh = make_wh(size=WarehouseSize.SMALL, wl=WorkloadType.REPORTING)
    assert wh.is_oversized_for_reporting is False


def test_wh_is_oversized_for_reporting_false_batch():
    wh = make_wh(size=WarehouseSize.LARGE, wl=WorkloadType.BATCH)
    assert wh.is_oversized_for_reporting is False


# ── CreditUsagePeriod ─────────────────────────────────────────────────────────

def test_period_duration_hours():
    p = make_period(start=T0, end=T1)
    assert abs(p.duration_hours - 1.0) < 1e-9


def test_period_cost_usd():
    p = make_period(credits=10.0, cost_per=3.0)
    assert abs(p.cost_usd - 30.0) < 1e-9


def test_period_average_credits_per_hour():
    p = make_period(credits=10.0, start=T0, end=T1)
    assert abs(p.average_credits_per_hour - 10.0) < 1e-9


def test_period_is_high_cost_true():
    p = make_period(credits=50.0, cost_per=3.0)  # 150 USD
    assert p.is_high_cost_period is True


def test_period_is_high_cost_false():
    p = make_period(credits=10.0, cost_per=3.0)  # 30 USD
    assert p.is_high_cost_period is False


# ── OptimizationRecommendation ────────────────────────────────────────────────

def make_rec(cur=WarehouseSize.LARGE, rec=WarehouseSize.MEDIUM,
             policy=SuspendPolicy.AGGRESSIVE, saving=50.0):
    return OptimizationRecommendation(
        warehouse_name="WH1", current_size=cur,
        recommended_size=rec, recommended_policy=policy,
        estimated_saving_pct=saving, reason="test",
    )


def test_rec_is_downsize():
    r = make_rec(cur=WarehouseSize.LARGE, rec=WarehouseSize.MEDIUM)
    assert r.is_downsize is True


def test_rec_is_upsize():
    r = make_rec(cur=WarehouseSize.MEDIUM, rec=WarehouseSize.LARGE)
    assert r.is_upsize is True


def test_rec_is_no_size_change():
    r = make_rec(cur=WarehouseSize.MEDIUM, rec=WarehouseSize.MEDIUM)
    assert r.is_no_size_change is True


def test_rec_credit_delta_downsize():
    r = make_rec(cur=WarehouseSize.LARGE, rec=WarehouseSize.MEDIUM)
    # MEDIUM=4, LARGE=8 => delta = -4
    assert abs(r.credit_delta_per_hour - (-4.0)) < 1e-9


def test_rec_credit_delta_upsize():
    r = make_rec(cur=WarehouseSize.MEDIUM, rec=WarehouseSize.LARGE)
    assert abs(r.credit_delta_per_hour - 4.0) < 1e-9


# ── SnowflakeWarehouseOptimizer ───────────────────────────────────────────────

def test_optimizer_register_and_get_warehouse():
    opt = make_optimizer()
    wh = make_wh()
    opt.register_warehouse(wh)
    assert opt.get_warehouse("WH1") is wh


def test_optimizer_duplicate_warehouse_raises():
    opt = make_optimizer()
    opt.register_warehouse(make_wh("WH1"))
    with pytest.raises(ValueError):
        opt.register_warehouse(make_wh("WH1"))


def test_optimizer_get_missing_warehouse_returns_none():
    opt = make_optimizer()
    assert opt.get_warehouse("MISSING") is None


def test_optimizer_warehouse_names():
    opt = make_optimizer()
    opt.register_warehouse(make_wh("A"))
    opt.register_warehouse(make_wh("B"))
    assert set(opt.warehouse_names) == {"A", "B"}


def test_optimizer_total_credits_used_all():
    opt = make_optimizer()
    opt.record_credit_usage(make_period("WH1", credits=5.0))
    opt.record_credit_usage(make_period("WH2", credits=3.0))
    assert abs(opt.total_credits_used() - 8.0) < 1e-9


def test_optimizer_total_credits_used_filtered():
    opt = make_optimizer()
    opt.record_credit_usage(make_period("WH1", credits=5.0))
    opt.record_credit_usage(make_period("WH2", credits=3.0))
    assert abs(opt.total_credits_used("WH1") - 5.0) < 1e-9


def test_optimizer_total_cost_usd():
    opt = make_optimizer()
    opt.record_credit_usage(make_period(credits=10.0, cost_per=3.0))
    assert abs(opt.total_cost_usd() - 30.0) < 1e-9


def test_optimizer_average_query_execution_seconds():
    opt = make_optimizer()
    opt.record_query(make_query(exec_s=10.0))
    opt.record_query(make_query(exec_s=20.0))
    assert abs(opt.average_query_execution_seconds() - 15.0) < 1e-9


def test_optimizer_average_query_empty():
    opt = make_optimizer()
    assert opt.average_query_execution_seconds() == 0.0


def test_optimizer_queue_ratio_overall():
    opt = make_optimizer()
    opt.record_query(make_query(exec_s=30.0, queue_s=10.0))  # ratio=0.25
    opt.record_query(make_query(exec_s=30.0, queue_s=10.0))  # ratio=0.25
    assert abs(opt.queue_ratio_overall() - 0.25) < 1e-9


def test_optimizer_slow_query_count():
    opt = make_optimizer()
    opt.record_query(make_query(exec_s=400.0))
    opt.record_query(make_query(exec_s=10.0))
    assert opt.slow_query_count() == 1


def test_optimizer_assess_status_optimal():
    opt = make_optimizer()
    opt.register_warehouse(make_wh("WH1", size=WarehouseSize.SMALL, wl=WorkloadType.BATCH))
    opt.record_query(make_query(exec_s=30.0, queue_s=0.0))
    assert opt.assess_warehouse_status("WH1") == OptimizationStatus.OPTIMAL


def test_optimizer_assess_status_over_provisioned_reporting():
    opt = make_optimizer()
    opt.register_warehouse(make_wh("WH1", size=WarehouseSize.LARGE, wl=WorkloadType.REPORTING))
    opt.record_query(make_query(exec_s=30.0, queue_s=0.0))
    assert opt.assess_warehouse_status("WH1") == OptimizationStatus.OVER_PROVISIONED


def test_optimizer_assess_status_under_provisioned():
    opt = make_optimizer()
    opt.register_warehouse(make_wh("WH1", size=WarehouseSize.SMALL, wl=WorkloadType.BATCH))
    # queue_ratio > 0.3 => 10/(10+20) = 0.333
    opt.record_query(make_query(exec_s=20.0, queue_s=10.0))
    assert opt.assess_warehouse_status("WH1") == OptimizationStatus.UNDER_PROVISIONED


def test_optimizer_assess_status_review_required_missing():
    opt = make_optimizer()
    assert opt.assess_warehouse_status("GHOST") == OptimizationStatus.REVIEW_REQUIRED


def test_optimizer_generate_recommendation_downsize():
    opt = make_optimizer()
    opt.register_warehouse(make_wh("WH1", size=WarehouseSize.LARGE, wl=WorkloadType.REPORTING))
    opt.record_query(make_query(exec_s=30.0, queue_s=0.0))
    rec = opt.generate_recommendation("WH1")
    assert rec.is_downsize


def test_optimizer_generate_recommendation_upsize():
    opt = make_optimizer()
    opt.register_warehouse(make_wh("WH1", size=WarehouseSize.SMALL, wl=WorkloadType.BATCH))
    opt.record_query(make_query(exec_s=20.0, queue_s=10.0))  # queue_ratio=0.333>0.3
    rec = opt.generate_recommendation("WH1")
    assert rec.is_upsize


def test_optimizer_generate_recommendation_optimal():
    opt = make_optimizer()
    opt.register_warehouse(make_wh("WH1", size=WarehouseSize.SMALL, wl=WorkloadType.BATCH))
    opt.record_query(make_query(exec_s=30.0, queue_s=0.0))
    rec = opt.generate_recommendation("WH1")
    assert rec.is_no_size_change


def test_optimizer_summary_keys():
    opt = make_optimizer()
    s = opt.summary
    for key in ("total_warehouses", "total_credits_used", "total_cost_usd",
                "query_count", "average_execution_seconds", "slow_queries"):
        assert key in s
