"""
Tests for KafkaObservabilityDashboard — metric collection, SLO evaluation,
alert management, Prometheus export, and dashboard snapshots.
"""
import pytest

from src.kafka_cluster_manager import BrokerInfo, KafkaClusterManager, TopicConfig
from src.consumer_group_orchestrator import ConsumerGroupConfig, ConsumerGroupOrchestrator
from src.kafka_observability_dashboard import (
    Alert,
    AlertSeverity,
    KafkaObservabilityDashboard,
    MetricPoint,
    SLODefinition,
    SLOStatus,
)


@pytest.fixture
def cluster_mgr():
    mgr = KafkaClusterManager("deliveroo-prod", ["b0:9092", "b1:9092", "b2:9092"])
    for i in range(3):
        mgr.register_broker(BrokerInfo(broker_id=i, host=f"b{i}", port=9092, is_controller=(i == 0)))
    cfg = TopicConfig(name="order-events", partitions=6, replication_factor=3, owner_team="orders")
    mgr.create_topic(cfg)
    return mgr


@pytest.fixture
def consumer_orch():
    orch = ConsumerGroupOrchestrator()
    cfg = ConsumerGroupConfig(group_id="order-processor", topics=["order-events"])
    orch.register_group(cfg)
    orch.set_log_end_offset("order-events", 0, 1000)
    orch.commit_offset("order-processor", "order-events", 0, 950)
    return orch


@pytest.fixture
def dashboard(cluster_mgr, consumer_orch):
    return KafkaObservabilityDashboard(cluster_mgr, consumer_orch)


# ---- metric collection ----

def test_record_metric(dashboard):
    m = MetricPoint("test_metric", 42.0, {"label": "value"})
    dashboard.record_metric(m)
    latest = dashboard.get_latest_metric("test_metric")
    assert latest is not None
    assert latest.value == 42.0


def test_get_latest_metric_none(dashboard):
    assert dashboard.get_latest_metric("nonexistent") is None


def test_metric_history(dashboard):
    for i in range(5):
        dashboard.record_metric(MetricPoint("counter", float(i)))
    history = dashboard.get_metric_history("counter", limit=3)
    assert len(history) == 3
    assert history[-1].value == 4.0


def test_record_topic_throughput(dashboard):
    dashboard.record_topic_throughput("order-events", 5000.0)
    latest = dashboard.get_latest_metric("kafka_topic_messages_per_second")
    assert latest is not None
    assert latest.value == 5000.0
    assert latest.labels.get("topic") == "order-events"


# ---- cluster metrics collection ----

def test_collect_cluster_metrics(dashboard):
    metrics = dashboard.collect_cluster_metrics()
    names = {m.name for m in metrics}
    assert "kafka_brokers_total" in names
    assert "kafka_topics_total" in names
    assert "kafka_under_replicated_partitions" in names
    assert "kafka_cluster_healthy" in names


def test_cluster_healthy_metric_value(dashboard):
    dashboard.collect_cluster_metrics()
    healthy = dashboard.get_latest_metric("kafka_cluster_healthy")
    assert healthy.value == 1.0


def test_cluster_metrics_broker_count(dashboard):
    dashboard.collect_cluster_metrics()
    m = dashboard.get_latest_metric("kafka_brokers_total")
    assert m.value == 3.0


# ---- lag metrics ----

def test_collect_lag_metrics(dashboard):
    reports = dashboard.collect_lag_metrics()
    assert "order-processor" in reports


def test_lag_metric_recorded(dashboard):
    dashboard.collect_lag_metrics()
    m = dashboard.get_latest_metric("kafka_consumer_group_lag")
    assert m is not None
    assert m.value >= 0


# ---- SLO management ----

def test_register_slo(dashboard):
    slo = SLODefinition("lag-slo", "kafka_consumer_group_lag", threshold=10000.0, operator="lt")
    dashboard.register_slo(slo)
    dashboard.collect_lag_metrics()
    eval_ = dashboard.evaluate_slo("lag-slo")
    assert eval_ is not None
    assert eval_.status == SLOStatus.MET


def test_slo_breached_when_lag_high(dashboard, consumer_orch):
    # Push lag well above threshold
    consumer_orch.set_log_end_offset("order-events", 0, 1_000_000)
    consumer_orch.commit_offset("order-processor", "order-events", 0, 0)
    dashboard.collect_lag_metrics()
    slo = SLODefinition("lag-slo", "kafka_consumer_group_lag", threshold=100.0, operator="lt",
                        at_risk_pct=0.5)
    dashboard.register_slo(slo)
    eval_ = dashboard.evaluate_slo("lag-slo")
    assert eval_.status == SLOStatus.BREACHED


def test_evaluate_all_slos(dashboard):
    dashboard.collect_lag_metrics()
    slo1 = SLODefinition("lag-slo", "kafka_consumer_group_lag", threshold=10000.0, operator="lt")
    slo2 = SLODefinition("broker-slo", "kafka_brokers_online", threshold=2.0, operator="gte")
    dashboard.register_slo(slo1)
    dashboard.register_slo(slo2)
    dashboard.collect_cluster_metrics()
    evals = dashboard.evaluate_all_slos()
    assert len(evals) == 2


def test_evaluate_nonexistent_slo(dashboard):
    assert dashboard.evaluate_slo("ghost-slo") is None


def test_slo_no_metric_returns_none(dashboard):
    slo = SLODefinition("orphan-slo", "nonexistent_metric", threshold=1.0, operator="lt")
    dashboard.register_slo(slo)
    eval_ = dashboard.evaluate_slo("orphan-slo")
    assert eval_ is None


# ---- alert management ----

def test_fire_alert(dashboard):
    alert = dashboard.fire_alert("test-alert", AlertSeverity.WARNING, "Test warning")
    assert alert.is_active is True
    assert alert.severity == AlertSeverity.WARNING


def test_resolve_alert(dashboard):
    dashboard.fire_alert("test-alert", AlertSeverity.WARNING, "msg")
    assert dashboard.resolve_alert("test-alert") is True
    active = dashboard.get_active_alerts()
    assert all(a.name != "test-alert" for a in active)


def test_resolve_nonexistent_alert(dashboard):
    assert dashboard.resolve_alert("ghost") is False


def test_get_active_alerts(dashboard):
    dashboard.fire_alert("a1", AlertSeverity.WARNING, "w1")
    dashboard.fire_alert("a2", AlertSeverity.CRITICAL, "c1")
    active = dashboard.get_active_alerts()
    assert len(active) == 2


def test_get_alerts_by_severity(dashboard):
    dashboard.fire_alert("a1", AlertSeverity.WARNING, "w")
    dashboard.fire_alert("a2", AlertSeverity.CRITICAL, "c")
    crits = dashboard.get_alerts_by_severity(AlertSeverity.CRITICAL)
    assert len(crits) == 1
    assert crits[0].name == "a2"


def test_check_auto_alerts_under_replicated(dashboard):
    # Simulate under-replicated partition
    parts = dashboard._cluster_mgr._partitions["order-events"]
    if parts:
        parts[0].isr_broker_ids = [0]
    fired = dashboard.check_auto_alerts()
    names = [a.name for a in fired]
    assert "under_replicated_partitions" in names


def test_check_auto_alerts_resolves_when_fixed(dashboard):
    dashboard.fire_alert("under_replicated_partitions", AlertSeverity.WARNING, "test")
    # Ensure no under-replicated partitions
    for parts in dashboard._cluster_mgr._partitions.values():
        for p in parts:
            p.isr_broker_ids = list(p.replica_broker_ids)
    dashboard.check_auto_alerts()
    active = dashboard.get_active_alerts()
    assert all(a.name != "under_replicated_partitions" for a in active)


# ---- Prometheus export ----

def test_prometheus_export(dashboard):
    dashboard.collect_cluster_metrics()
    export = dashboard.export_prometheus_metrics()
    assert "kafka_brokers_total" in export
    assert "kafka_topics_total" in export


def test_metric_point_to_prometheus():
    m = MetricPoint("kafka_lag", 123.0, {"group": "test-group"})
    text = m.to_prometheus()
    assert 'kafka_lag{group="test-group"} 123.0' == text


def test_metric_point_no_labels():
    m = MetricPoint("simple_metric", 42.0)
    text = m.to_prometheus()
    assert text == "simple_metric 42.0"


# ---- dashboard snapshot ----

def test_take_snapshot(dashboard):
    dashboard.collect_cluster_metrics()
    dashboard.collect_lag_metrics()
    snap = dashboard.take_snapshot()
    assert snap.cluster_health is not None
    assert snap.lag_reports is not None
    assert isinstance(snap.metrics, list)


def test_snapshot_overall_healthy(dashboard):
    snap = dashboard.take_snapshot()
    assert isinstance(snap.overall_healthy, bool)


def test_snapshot_healthy_cluster(dashboard):
    snap = dashboard.take_snapshot()
    # No critical alerts, no SLO breaches, healthy cluster
    from src.kafka_cluster_manager import ClusterState
    assert snap.cluster_health.state == ClusterState.HEALTHY
