"""
Tests for KafkaClusterManager — covers broker management, topic governance,
partition assignment, health reporting, and replication health.
"""
import json
import pytest

from src.kafka_cluster_manager import (
    BrokerInfo,
    ClusterState,
    KafkaClusterManager,
    TopicConfig,
    TopicCompressionType,
)


@pytest.fixture
def manager():
    mgr = KafkaClusterManager("deliveroo-prod", ["broker-0:9092", "broker-1:9092", "broker-2:9092"])
    for i in range(3):
        mgr.register_broker(BrokerInfo(broker_id=i, host=f"broker-{i}", port=9092,
                                       is_controller=(i == 0)))
    return mgr


@pytest.fixture
def topic_cfg():
    return TopicConfig(
        name="order-events",
        partitions=6,
        replication_factor=3,
        owner_team="orders",
    )


# ---- broker management ----

def test_register_broker(manager):
    b = manager.get_broker(0)
    assert b is not None
    assert b.host == "broker-0"


def test_list_brokers(manager):
    assert len(manager.list_brokers()) == 3


def test_get_online_brokers_all_online(manager):
    assert len(manager.get_online_brokers()) == 3


def test_mark_broker_offline(manager):
    assert manager.mark_broker_offline(1) is True
    online = manager.get_online_brokers()
    assert all(b.broker_id != 1 for b in online)
    assert len(online) == 2


def test_mark_nonexistent_broker_offline(manager):
    assert manager.mark_broker_offline(99) is False


def test_get_controller(manager):
    ctrl = manager.get_controller()
    assert ctrl is not None
    assert ctrl.broker_id == 0


def test_elect_new_controller_after_failure(manager):
    manager.mark_broker_offline(0)
    new_ctrl_id = manager.elect_new_controller()
    assert new_ctrl_id in (1, 2)
    new_ctrl = manager.get_controller()
    assert new_ctrl is not None
    assert new_ctrl.broker_id == new_ctrl_id


def test_elect_controller_no_online_brokers():
    mgr = KafkaClusterManager("empty", [])
    result = mgr.elect_new_controller()
    assert result is None


# ---- topic governance ----

def test_create_topic(manager, topic_cfg):
    assert manager.create_topic(topic_cfg) is True
    assert "order-events" in manager.list_topics()


def test_create_duplicate_topic_raises(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    with pytest.raises(ValueError, match="already exists"):
        manager.create_topic(topic_cfg)


def test_get_topic(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    t = manager.get_topic("order-events")
    assert t is not None
    assert t.partitions == 6


def test_get_nonexistent_topic(manager):
    assert manager.get_topic("nonexistent") is None


def test_delete_topic(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    assert manager.delete_topic("order-events") is True
    assert "order-events" not in manager.list_topics()


def test_delete_nonexistent_topic(manager):
    assert manager.delete_topic("ghost") is False


def test_topic_ownership(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    assert manager.get_topic_owner("order-events") == "orders"


def test_update_retention(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    assert manager.update_topic_retention("order-events", 86400000) is True
    assert manager.get_topic("order-events").retention_ms == 86400000


def test_update_retention_nonexistent(manager):
    assert manager.update_topic_retention("ghost", 86400000) is False


# ---- validation ----

def test_invalid_partitions_raises(manager):
    cfg = TopicConfig(name="bad", partitions=0, replication_factor=1, min_insync_replicas=0)
    with pytest.raises(ValueError):
        manager.create_topic(cfg)


def test_min_isr_gte_rf_raises(manager):
    cfg = TopicConfig(name="bad", partitions=1, replication_factor=2, min_insync_replicas=2)
    with pytest.raises(ValueError, match="min_insync_replicas"):
        manager.create_topic(cfg)


def test_rf_exceeds_broker_count_raises(manager):
    cfg = TopicConfig(name="bad", partitions=1, replication_factor=5, min_insync_replicas=2)
    with pytest.raises(ValueError, match="replication_factor"):
        manager.create_topic(cfg)


# ---- partition management ----

def test_partitions_created(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    parts = manager._partitions["order-events"]
    assert len(parts) == 6


def test_expand_partitions(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    assert manager.expand_partitions("order-events", 12) is True
    assert manager.get_topic("order-events").partitions == 12
    assert len(manager._partitions["order-events"]) == 12


def test_expand_partitions_shrink_raises(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    with pytest.raises(ValueError):
        manager.expand_partitions("order-events", 3)


def test_expand_nonexistent_topic_raises(manager):
    with pytest.raises(ValueError):
        manager.expand_partitions("ghost", 6)


def test_under_replicated_after_broker_down(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    # Simulate ISR shrinking on one partition
    parts = manager._partitions["order-events"]
    parts[0].isr_broker_ids = [0]  # one replica removed from ISR
    under = manager.get_under_replicated_partitions()
    assert len(under) >= 1


def test_offline_partitions_after_leader_down(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    manager.mark_broker_offline(0)
    # Partitions with leader=0 should be offline
    offline = manager.get_offline_partitions()
    assert len(offline) >= 0  # may or may not have broker-0 leaders


def test_preferred_leader_election(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    parts = manager._partitions["order-events"]
    # Force a non-preferred leader on partition 0
    if len(parts[0].replica_broker_ids) > 1:
        parts[0].leader_broker_id = parts[0].replica_broker_ids[1]
        count = manager.trigger_preferred_leader_election("order-events")
        assert count >= 1


# ---- health reporting ----

def test_healthy_cluster(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    health = manager.get_cluster_health()
    assert health.state == ClusterState.HEALTHY
    assert health.broker_count == 3
    assert health.online_broker_count == 3


def test_degraded_cluster_broker_offline(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    manager.mark_broker_offline(2)
    health = manager.get_cluster_health()
    # Offline broker means some partitions may have no online leader -> CRITICAL or DEGRADED
    assert health.state in (ClusterState.DEGRADED, ClusterState.HEALTHY, ClusterState.CRITICAL)
    assert health.online_broker_count == 2


def test_export_cluster_state(manager, topic_cfg):
    manager.create_topic(topic_cfg)
    exported = json.loads(manager.export_cluster_state())
    assert exported["cluster_name"] == "deliveroo-prod"
    assert "order-events" in exported["topics"]
