"""
KafkaClusterManager — manages multi-broker Kafka cluster state, topic governance,
partition assignments, and replication health.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional


class ClusterState(Enum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    CRITICAL = "critical"
    UNKNOWN = "unknown"


class TopicCompressionType(Enum):
    NONE = "none"
    GZIP = "gzip"
    SNAPPY = "snappy"
    LZ4 = "lz4"
    ZSTD = "zstd"


@dataclass
class BrokerInfo:
    broker_id: int
    host: str
    port: int
    rack: Optional[str] = None
    is_controller: bool = False
    is_online: bool = True


@dataclass
class TopicConfig:
    name: str
    partitions: int
    replication_factor: int
    retention_ms: int = 604800000  # 7 days
    compression_type: TopicCompressionType = TopicCompressionType.SNAPPY
    cleanup_policy: str = "delete"
    min_insync_replicas: int = 2
    owner_team: str = "platform"
    schema_subject: Optional[str] = None


@dataclass
class PartitionMetadata:
    topic: str
    partition_id: int
    leader_broker_id: int
    replica_broker_ids: List[int]
    isr_broker_ids: List[int]

    @property
    def is_under_replicated(self) -> bool:
        return len(self.isr_broker_ids) < len(self.replica_broker_ids)

    @property
    def has_preferred_leader(self) -> bool:
        return (
            len(self.replica_broker_ids) > 0
            and self.leader_broker_id == self.replica_broker_ids[0]
        )


@dataclass
class ClusterHealthReport:
    timestamp: float
    state: ClusterState
    broker_count: int
    online_broker_count: int
    topic_count: int
    under_replicated_partitions: int
    offline_partitions: int
    controller_broker_id: Optional[int]
    issues: List[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "timestamp": self.timestamp,
            "state": self.state.value,
            "broker_count": self.broker_count,
            "online_broker_count": self.online_broker_count,
            "topic_count": self.topic_count,
            "under_replicated_partitions": self.under_replicated_partitions,
            "offline_partitions": self.offline_partitions,
            "controller_broker_id": self.controller_broker_id,
            "issues": self.issues,
        }


class KafkaClusterManager:
    """
    Manages Kafka cluster state, broker health, topic governance, and
    partition assignment. Designed for Deliveroo-scale multi-broker Kafka
    deployments on EKS with Strimzi operator.
    """

    def __init__(self, cluster_name: str, bootstrap_servers: List[str]):
        self.cluster_name = cluster_name
        self.bootstrap_servers = bootstrap_servers
        self._brokers: Dict[int, BrokerInfo] = {}
        self._topics: Dict[str, TopicConfig] = {}
        self._partitions: Dict[str, List[PartitionMetadata]] = {}
        self._topic_ownership: Dict[str, str] = {}

    # ---- broker management ----

    def register_broker(self, broker: BrokerInfo) -> None:
        """Register a broker in the cluster state."""
        self._brokers[broker.broker_id] = broker

    def get_broker(self, broker_id: int) -> Optional[BrokerInfo]:
        return self._brokers.get(broker_id)

    def list_brokers(self) -> List[BrokerInfo]:
        return list(self._brokers.values())

    def get_online_brokers(self) -> List[BrokerInfo]:
        return [b for b in self._brokers.values() if b.is_online]

    def get_controller(self) -> Optional[BrokerInfo]:
        for broker in self._brokers.values():
            if broker.is_controller:
                return broker
        return None

    def mark_broker_offline(self, broker_id: int) -> bool:
        """Mark a broker as offline and return True if found."""
        broker = self._brokers.get(broker_id)
        if broker is None:
            return False
        broker.is_online = False
        broker.is_controller = False
        return True

    def elect_new_controller(self) -> Optional[int]:
        """Elect the lowest-ID online broker as controller."""
        online = sorted(self.get_online_brokers(), key=lambda b: b.broker_id)
        if not online:
            return None
        # clear previous controller
        for b in self._brokers.values():
            b.is_controller = False
        online[0].is_controller = True
        return online[0].broker_id

    # ---- topic governance ----

    def create_topic(self, config: TopicConfig) -> bool:
        """Create a topic with governance validation."""
        if config.name in self._topics:
            raise ValueError(f"Topic '{config.name}' already exists")
        self._validate_topic_config(config)
        self._topics[config.name] = config
        self._topic_ownership[config.name] = config.owner_team
        self._partitions[config.name] = self._assign_partitions(config)
        return True

    def _validate_topic_config(self, config: TopicConfig) -> None:
        if config.partitions < 1:
            raise ValueError("partitions must be >= 1")
        if config.replication_factor < 1:
            raise ValueError("replication_factor must be >= 1")
        if config.min_insync_replicas >= config.replication_factor:
            raise ValueError(
                "min_insync_replicas must be < replication_factor"
            )
        online_count = len(self.get_online_brokers())
        if online_count > 0 and config.replication_factor > online_count:
            raise ValueError(
                f"replication_factor ({config.replication_factor}) exceeds "
                f"online broker count ({online_count})"
            )

    def _assign_partitions(self, config: TopicConfig) -> List[PartitionMetadata]:
        brokers = [b.broker_id for b in self.get_online_brokers()]
        if not brokers:
            brokers = list(self._brokers.keys()) or [0]
        partitions = []
        for i in range(config.partitions):
            leader = brokers[i % len(brokers)]
            replicas = [
                brokers[(i + j) % len(brokers)]
                for j in range(min(config.replication_factor, len(brokers)))
            ]
            # deduplicate while preserving order
            seen = set()
            replicas = [x for x in replicas if not (x in seen or seen.add(x))]
            partitions.append(
                PartitionMetadata(
                    topic=config.name,
                    partition_id=i,
                    leader_broker_id=leader,
                    replica_broker_ids=replicas,
                    isr_broker_ids=list(replicas),
                )
            )
        return partitions

    def get_topic(self, name: str) -> Optional[TopicConfig]:
        return self._topics.get(name)

    def list_topics(self) -> List[str]:
        return list(self._topics.keys())

    def delete_topic(self, name: str) -> bool:
        if name not in self._topics:
            return False
        del self._topics[name]
        del self._partitions[name]
        self._topic_ownership.pop(name, None)
        return True

    def get_topic_owner(self, name: str) -> Optional[str]:
        return self._topic_ownership.get(name)

    def update_topic_retention(self, name: str, retention_ms: int) -> bool:
        topic = self._topics.get(name)
        if topic is None:
            return False
        topic.retention_ms = retention_ms
        return True

    # ---- partition & replication health ----

    def get_under_replicated_partitions(self) -> List[PartitionMetadata]:
        result = []
        for parts in self._partitions.values():
            result.extend(p for p in parts if p.is_under_replicated)
        return result

    def get_offline_partitions(self) -> List[PartitionMetadata]:
        online_ids = {b.broker_id for b in self.get_online_brokers()}
        result = []
        for parts in self._partitions.values():
            for p in parts:
                if p.leader_broker_id not in online_ids:
                    result.append(p)
        return result

    def trigger_preferred_leader_election(self, topic: str) -> int:
        """Reset leaders to preferred (first replica). Returns reassigned count."""
        parts = self._partitions.get(topic, [])
        count = 0
        for p in parts:
            if p.replica_broker_ids and p.leader_broker_id != p.replica_broker_ids[0]:
                p.leader_broker_id = p.replica_broker_ids[0]
                count += 1
        return count

    def expand_partitions(self, topic: str, new_partition_count: int) -> bool:
        """Increase partition count for a topic (cannot shrink)."""
        config = self._topics.get(topic)
        if config is None:
            raise ValueError(f"Topic '{topic}' not found")
        if new_partition_count <= config.partitions:
            raise ValueError("Cannot reduce partition count")
        old_count = config.partitions
        config.partitions = new_partition_count
        existing = self._partitions.get(topic, [])
        brokers = [b.broker_id for b in self.get_online_brokers()] or [0]
        for i in range(old_count, new_partition_count):
            leader = brokers[i % len(brokers)]
            replicas = [
                brokers[(i + j) % len(brokers)]
                for j in range(min(config.replication_factor, len(brokers)))
            ]
            seen: set = set()
            replicas = [x for x in replicas if not (x in seen or seen.add(x))]
            existing.append(
                PartitionMetadata(
                    topic=topic,
                    partition_id=i,
                    leader_broker_id=leader,
                    replica_broker_ids=replicas,
                    isr_broker_ids=list(replicas),
                )
            )
        self._partitions[topic] = existing
        return True

    # ---- health reporting ----

    def get_cluster_health(self) -> ClusterHealthReport:
        under_replicated = len(self.get_under_replicated_partitions())
        offline = len(self.get_offline_partitions())
        controller = self.get_controller()
        issues: List[str] = []

        if not controller:
            issues.append("No active controller broker")
        if under_replicated > 0:
            issues.append(f"{under_replicated} under-replicated partitions")
        if offline > 0:
            issues.append(f"{offline} offline partitions")

        online_count = len(self.get_online_brokers())
        total_count = len(self._brokers)
        if total_count > 0 and online_count < total_count:
            issues.append(
                f"{total_count - online_count}/{total_count} brokers offline"
            )

        if offline > 0 or not self._brokers:
            state = ClusterState.CRITICAL
        elif under_replicated > 0 or online_count < total_count:
            state = ClusterState.DEGRADED
        elif total_count == 0:
            state = ClusterState.UNKNOWN
        else:
            state = ClusterState.HEALTHY

        return ClusterHealthReport(
            timestamp=time.time(),
            state=state,
            broker_count=total_count,
            online_broker_count=online_count,
            topic_count=len(self._topics),
            under_replicated_partitions=under_replicated,
            offline_partitions=offline,
            controller_broker_id=controller.broker_id if controller else None,
            issues=issues,
        )

    def export_cluster_state(self) -> str:
        """Export cluster state as JSON for audit/backup."""
        topics = {
            name: {
                "partitions": cfg.partitions,
                "replication_factor": cfg.replication_factor,
                "retention_ms": cfg.retention_ms,
                "owner_team": cfg.owner_team,
            }
            for name, cfg in self._topics.items()
        }
        return json.dumps(
            {
                "cluster_name": self.cluster_name,
                "brokers": [b.broker_id for b in self._brokers.values()],
                "topics": topics,
            },
            indent=2,
        )
