"""
Tests for ConsumerGroupOrchestrator — group lifecycle, offset management,
lag calculation, member heartbeats, and partition assignment.
"""
import time
import pytest

from src.consumer_group_orchestrator import (
    ConsumerGroupConfig,
    ConsumerGroupOrchestrator,
    ConsumerGroupState,
    ConsumerMember,
    OffsetResetPolicy,
)


@pytest.fixture
def orch():
    return ConsumerGroupOrchestrator()


@pytest.fixture
def group_cfg():
    return ConsumerGroupConfig(
        group_id="order-processor",
        topics=["order-events"],
        owner_team="orders",
    )


@pytest.fixture
def member():
    return ConsumerMember(
        member_id="consumer-0",
        client_id="order-service",
        host="10.0.0.1",
    )


# ---- group registration ----

def test_register_group(orch, group_cfg):
    assert orch.register_group(group_cfg) is True
    assert "order-processor" in orch.list_groups()


def test_register_duplicate_group(orch, group_cfg):
    orch.register_group(group_cfg)
    assert orch.register_group(group_cfg) is False


def test_get_group(orch, group_cfg):
    orch.register_group(group_cfg)
    g = orch.get_group("order-processor")
    assert g is not None
    assert g.group_id == "order-processor"


def test_get_nonexistent_group(orch):
    assert orch.get_group("ghost") is None


def test_delete_group(orch, group_cfg):
    orch.register_group(group_cfg)
    assert orch.delete_group("order-processor") is True
    assert "order-processor" not in orch.list_groups()


def test_delete_nonexistent_group(orch):
    assert orch.delete_group("ghost") is False


def test_initial_group_state(orch, group_cfg):
    orch.register_group(group_cfg)
    assert orch.get_group_state("order-processor") == ConsumerGroupState.EMPTY


# ---- member management ----

def test_join_group(orch, group_cfg, member):
    orch.register_group(group_cfg)
    assert orch.join_group("order-processor", member) is True
    assert len(orch.get_group_members("order-processor")) == 1


def test_join_unregistered_group_raises(orch, member):
    with pytest.raises(ValueError):
        orch.join_group("ghost", member)


def test_group_state_rebalancing_after_join(orch, group_cfg, member):
    orch.register_group(group_cfg)
    orch.join_group("order-processor", member)
    assert orch.get_group_state("order-processor") == ConsumerGroupState.REBALANCING


def test_complete_rebalance_stable(orch, group_cfg, member):
    orch.register_group(group_cfg)
    orch.join_group("order-processor", member)
    assert orch.complete_rebalance("order-processor") is True
    assert orch.get_group_state("order-processor") == ConsumerGroupState.STABLE


def test_leave_group(orch, group_cfg, member):
    orch.register_group(group_cfg)
    orch.join_group("order-processor", member)
    assert orch.leave_group("order-processor", "consumer-0") is True
    assert len(orch.get_group_members("order-processor")) == 0


def test_leave_nonexistent_member(orch, group_cfg):
    orch.register_group(group_cfg)
    assert orch.leave_group("order-processor", "ghost-member") is False


def test_heartbeat(orch, group_cfg, member):
    orch.register_group(group_cfg)
    orch.join_group("order-processor", member)
    assert orch.heartbeat("order-processor", "consumer-0") is True


def test_member_alive_after_heartbeat(orch, group_cfg, member):
    orch.register_group(group_cfg)
    orch.join_group("order-processor", member)
    orch.heartbeat("order-processor", "consumer-0")
    alive = orch.get_alive_members("order-processor")
    assert len(alive) == 1


# ---- offset management ----

def test_commit_offset(orch, group_cfg):
    orch.register_group(group_cfg)
    orch.set_log_end_offset("order-events", 0, 1000)
    assert orch.commit_offset("order-processor", "order-events", 0, 900) is True
    assert orch.get_committed_offset("order-processor", "order-events", 0) == 900


def test_commit_unregistered_group(orch):
    assert orch.commit_offset("ghost", "t", 0, 100) is False


def test_get_committed_offset_missing(orch, group_cfg):
    orch.register_group(group_cfg)
    assert orch.get_committed_offset("order-processor", "order-events", 0) is None


def test_reset_offset_earliest(orch, group_cfg):
    orch.register_group(group_cfg)
    orch.set_log_end_offset("order-events", 0, 1000)
    orch.commit_offset("order-processor", "order-events", 0, 900)
    count = orch.reset_offsets("order-processor", "order-events", [0], OffsetResetPolicy.EARLIEST, earliest_offset=0)
    assert count == 1
    assert orch.get_committed_offset("order-processor", "order-events", 0) == 0


def test_reset_offset_blocked_when_stable(orch, group_cfg, member):
    orch.register_group(group_cfg)
    orch.join_group("order-processor", member)
    orch.complete_rebalance("order-processor")
    with pytest.raises(ValueError, match="Stable"):
        orch.reset_offsets("order-processor", "order-events", [0], OffsetResetPolicy.EARLIEST)


def test_reset_offset_unregistered_group(orch):
    with pytest.raises(ValueError):
        orch.reset_offsets("ghost", "t", [0], OffsetResetPolicy.EARLIEST)


# ---- lag calculation ----

def test_zero_lag_when_caught_up(orch, group_cfg):
    orch.register_group(group_cfg)
    orch.set_log_end_offset("order-events", 0, 500)
    orch.commit_offset("order-processor", "order-events", 0, 500)
    report = orch.calculate_lag("order-processor")
    assert report.total_lag == 0
    assert report.is_healthy is True


def test_lag_calculation(orch, group_cfg):
    orch.register_group(group_cfg)
    orch.set_log_end_offset("order-events", 0, 1000)
    orch.commit_offset("order-processor", "order-events", 0, 900)
    report = orch.calculate_lag("order-processor")
    assert report.total_lag == 100


def test_lag_above_threshold_unhealthy(orch, group_cfg):
    orch.register_group(group_cfg)
    orch.set_log_end_offset("order-events", 0, 50000)
    orch.commit_offset("order-processor", "order-events", 0, 0)
    report = orch.calculate_lag("order-processor", lag_threshold=10000)
    assert report.is_healthy is False


def test_identify_lagging_groups(orch, group_cfg):
    orch.register_group(group_cfg)
    orch.set_log_end_offset("order-events", 0, 100000)
    orch.commit_offset("order-processor", "order-events", 0, 0)
    lagging = orch.identify_lagging_groups(threshold=1000)
    assert "order-processor" in lagging


# ---- partition assignment ----

def test_partition_assignment_round_robin(orch, group_cfg):
    orch.register_group(group_cfg)
    for i in range(3):
        m = ConsumerMember(member_id=f"c-{i}", client_id=f"svc-{i}", host=f"10.0.0.{i}")
        orch.join_group("order-processor", m)
    orch.complete_rebalance("order-processor")
    assignment = orch.assign_partitions("order-processor", "order-events", 6)
    total = sum(len(v) for v in assignment.values())
    assert total == 6


def test_assignment_empty_when_no_members(orch, group_cfg):
    orch.register_group(group_cfg)
    assignment = orch.assign_partitions("order-processor", "order-events", 6)
    assert assignment == {}


# ---- group summary ----

def test_group_summary(orch, group_cfg, member):
    orch.register_group(group_cfg)
    orch.join_group("order-processor", member)
    summary = orch.get_group_summary("order-processor")
    assert summary["group_id"] == "order-processor"
    assert summary["member_count"] == 1


def test_group_summary_nonexistent(orch):
    summary = orch.get_group_summary("ghost")
    assert summary == {}
