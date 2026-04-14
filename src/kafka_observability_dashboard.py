"""
KafkaObservabilityDashboard — aggregates broker health, consumer lag,
topic throughput, partition status, and SLO compliance metrics for
Prometheus/Grafana-style dashboards on the Deliveroo Kafka platform.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from .consumer_group_orchestrator import ConsumerGroupOrchestrator, LagReport
from .kafka_cluster_manager import ClusterHealthReport, ClusterState, KafkaClusterManager


class AlertSeverity(Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class SLOStatus(Enum):
    MET = "met"
    AT_RISK = "at_risk"
    BREACHED = "breached"


@dataclass
class MetricPoint:
    name: str
    value: float
    labels: Dict[str, str] = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)
    unit: str = ""

    def to_prometheus(self) -> str:
        label_str = ",".join(f'{k}="{v}"' for k, v in self.labels.items())
        if label_str:
            return f'{self.name}{{{label_str}}} {self.value}'
        return f"{self.name} {self.value}"


@dataclass
class Alert:
    name: str
    severity: AlertSeverity
    message: str
    labels: Dict[str, str] = field(default_factory=dict)
    triggered_at: float = field(default_factory=time.time)
    resolved_at: Optional[float] = None

    @property
    def is_active(self) -> bool:
        return self.resolved_at is None

    def resolve(self) -> None:
        self.resolved_at = time.time()


@dataclass
class SLODefinition:
    name: str
    metric_name: str
    threshold: float
    operator: str  # "lt", "gt", "lte", "gte"
    window_minutes: int = 60
    at_risk_pct: float = 0.9  # fraction of threshold that triggers at_risk


@dataclass
class SLOEvaluation:
    slo_name: str
    current_value: float
    threshold: float
    status: SLOStatus
    compliance_pct: float
    evaluated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict:
        return {
            "slo_name": self.slo_name,
            "current_value": self.current_value,
            "threshold": self.threshold,
            "status": self.status.value,
            "compliance_pct": self.compliance_pct,
            "evaluated_at": self.evaluated_at,
        }


@dataclass
class DashboardSnapshot:
    timestamp: float
    cluster_health: ClusterHealthReport
    active_alerts: List[Alert]
    slo_evaluations: List[SLOEvaluation]
    metrics: List[MetricPoint]
    lag_reports: Dict[str, LagReport]

    @property
    def overall_healthy(self) -> bool:
        critical_alerts = [
            a for a in self.active_alerts
            if a.severity == AlertSeverity.CRITICAL and a.is_active
        ]
        slo_breaches = [
            s for s in self.slo_evaluations
            if s.status == SLOStatus.BREACHED
        ]
        return (
            self.cluster_health.state == ClusterState.HEALTHY
            and not critical_alerts
            and not slo_breaches
        )


class KafkaObservabilityDashboard:
    """
    Aggregates Kafka platform observability data into Prometheus-compatible
    metrics, SLO evaluations, and alert management. Designed to power
    Grafana dashboards for the Deliveroo Kafka platform.
    """

    def __init__(
        self,
        cluster_manager: KafkaClusterManager,
        consumer_orchestrator: ConsumerGroupOrchestrator,
    ):
        self._cluster_mgr = cluster_manager
        self._consumer_orch = consumer_orchestrator
        self._alerts: Dict[str, Alert] = {}
        self._slo_definitions: Dict[str, SLODefinition] = {}
        self._metric_series: Dict[str, List[MetricPoint]] = {}
        self._throughput: Dict[str, float] = {}  # topic -> msgs/sec
        self._alert_rules: List[Tuple[str, Any]] = []

    # ---- metric collection ----

    def record_metric(self, point: MetricPoint) -> None:
        self._metric_series.setdefault(point.name, []).append(point)

    def record_topic_throughput(self, topic: str, msgs_per_sec: float) -> None:
        self._throughput[topic] = msgs_per_sec
        self.record_metric(
            MetricPoint(
                name="kafka_topic_messages_per_second",
                value=msgs_per_sec,
                labels={"topic": topic},
            )
        )

    def get_latest_metric(self, name: str) -> Optional[MetricPoint]:
        series = self._metric_series.get(name, [])
        return series[-1] if series else None

    def get_metric_history(
        self, name: str, limit: int = 100
    ) -> List[MetricPoint]:
        return self._metric_series.get(name, [])[-limit:]

    # ---- cluster metrics ----

    def collect_cluster_metrics(self) -> List[MetricPoint]:
        health = self._cluster_mgr.get_cluster_health()
        now = time.time()
        metrics = [
            MetricPoint("kafka_brokers_total", health.broker_count,
                        {"cluster": self._cluster_mgr.cluster_name}, now),
            MetricPoint("kafka_brokers_online", health.online_broker_count,
                        {"cluster": self._cluster_mgr.cluster_name}, now),
            MetricPoint("kafka_topics_total", health.topic_count,
                        {"cluster": self._cluster_mgr.cluster_name}, now),
            MetricPoint("kafka_under_replicated_partitions",
                        health.under_replicated_partitions,
                        {"cluster": self._cluster_mgr.cluster_name}, now),
            MetricPoint("kafka_offline_partitions",
                        health.offline_partitions,
                        {"cluster": self._cluster_mgr.cluster_name}, now),
            MetricPoint("kafka_cluster_healthy",
                        1.0 if health.state == ClusterState.HEALTHY else 0.0,
                        {"cluster": self._cluster_mgr.cluster_name}, now),
        ]
        for m in metrics:
            self.record_metric(m)
        return metrics

    # ---- consumer lag metrics ----

    def collect_lag_metrics(self) -> Dict[str, LagReport]:
        groups = self._consumer_orch.list_groups()
        reports = {}
        for gid in groups:
            report = self._consumer_orch.calculate_lag(gid)
            reports[gid] = report
            self.record_metric(
                MetricPoint(
                    "kafka_consumer_group_lag",
                    float(report.total_lag),
                    {"group_id": gid},
                )
            )
            self.record_metric(
                MetricPoint(
                    "kafka_consumer_group_healthy",
                    1.0 if report.is_healthy else 0.0,
                    {"group_id": gid},
                )
            )
        return reports

    # ---- SLO management ----

    def register_slo(self, slo: SLODefinition) -> None:
        self._slo_definitions[slo.name] = slo

    def evaluate_slo(self, slo_name: str) -> Optional[SLOEvaluation]:
        slo = self._slo_definitions.get(slo_name)
        if slo is None:
            return None
        latest = self.get_latest_metric(slo.metric_name)
        if latest is None:
            return None
        value = latest.value
        threshold = slo.threshold

        def _passes(v: float, t: float, op: str) -> bool:
            return (
                (op == "lt" and v < t)
                or (op == "lte" and v <= t)
                or (op == "gt" and v > t)
                or (op == "gte" and v >= t)
            )

        if _passes(value, threshold, slo.operator):
            status = SLOStatus.MET
            compliance_pct = 100.0
        else:
            at_risk_threshold = threshold * slo.at_risk_pct
            if _passes(value, at_risk_threshold, slo.operator):
                status = SLOStatus.AT_RISK
                compliance_pct = 90.0
            else:
                status = SLOStatus.BREACHED
                compliance_pct = 0.0

        return SLOEvaluation(
            slo_name=slo_name,
            current_value=value,
            threshold=threshold,
            status=status,
            compliance_pct=compliance_pct,
        )

    def evaluate_all_slos(self) -> List[SLOEvaluation]:
        results = []
        for name in self._slo_definitions:
            ev = self.evaluate_slo(name)
            if ev:
                results.append(ev)
        return results

    # ---- alert management ----

    def fire_alert(
        self,
        name: str,
        severity: AlertSeverity,
        message: str,
        labels: Optional[Dict[str, str]] = None,
    ) -> Alert:
        alert = Alert(
            name=name,
            severity=severity,
            message=message,
            labels=labels or {},
        )
        self._alerts[name] = alert
        return alert

    def resolve_alert(self, name: str) -> bool:
        alert = self._alerts.get(name)
        if alert is None or not alert.is_active:
            return False
        alert.resolve()
        return True

    def get_active_alerts(self) -> List[Alert]:
        return [a for a in self._alerts.values() if a.is_active]

    def get_alerts_by_severity(
        self, severity: AlertSeverity
    ) -> List[Alert]:
        return [
            a for a in self._alerts.values()
            if a.severity == severity and a.is_active
        ]

    def check_auto_alerts(self) -> List[Alert]:
        """Automatically fire/resolve alerts based on current state."""
        fired: List[Alert] = []
        health = self._cluster_mgr.get_cluster_health()

        if health.under_replicated_partitions > 0:
            a = self.fire_alert(
                "under_replicated_partitions",
                AlertSeverity.WARNING,
                f"{health.under_replicated_partitions} under-replicated partitions",
                {"cluster": self._cluster_mgr.cluster_name},
            )
            fired.append(a)
        else:
            self.resolve_alert("under_replicated_partitions")

        if health.offline_partitions > 0:
            a = self.fire_alert(
                "offline_partitions",
                AlertSeverity.CRITICAL,
                f"{health.offline_partitions} offline partitions",
                {"cluster": self._cluster_mgr.cluster_name},
            )
            fired.append(a)
        else:
            self.resolve_alert("offline_partitions")

        lagging = self._consumer_orch.identify_lagging_groups()
        for gid in lagging:
            a = self.fire_alert(
                f"consumer_lag_{gid}",
                AlertSeverity.WARNING,
                f"Consumer group {gid} exceeds lag threshold",
                {"group_id": gid},
            )
            fired.append(a)

        return fired

    # ---- dashboard snapshot ----

    def take_snapshot(self) -> DashboardSnapshot:
        cluster_metrics = self.collect_cluster_metrics()
        lag_reports = self.collect_lag_metrics()
        self.check_auto_alerts()
        slo_evals = self.evaluate_all_slos()
        all_metrics = [
            m for series in self._metric_series.values()
            for m in series[-1:]  # latest per metric name
        ]
        return DashboardSnapshot(
            timestamp=time.time(),
            cluster_health=self._cluster_mgr.get_cluster_health(),
            active_alerts=self.get_active_alerts(),
            slo_evaluations=slo_evals,
            metrics=all_metrics,
            lag_reports=lag_reports,
        )

    def export_prometheus_metrics(self) -> str:
        """Export all latest metrics in Prometheus text format."""
        lines = []
        for name, series in self._metric_series.items():
            if series:
                lines.append(series[-1].to_prometheus())
        return "\n".join(lines)
