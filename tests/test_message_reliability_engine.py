"""
Tests for MessageReliabilityEngine — idempotency, retry logic, DLQ routing,
delivery reporting, and producer config validation.
"""
import pytest

from src.message_reliability_engine import (
    AckMode,
    DeliveryStatus,
    Message,
    MessageReliabilityEngine,
    ProducerConfig,
    RetryPolicy,
)


@pytest.fixture
def engine():
    return MessageReliabilityEngine()


@pytest.fixture
def msg():
    return Message(topic="order-events", key="order-123", value={"order_id": "123", "status": "placed"})


# ---- producer config validation ----

def test_idempotent_requires_acks_all():
    cfg = ProducerConfig(enable_idempotence=True, acks=AckMode.LEADER)
    with pytest.raises(ValueError, match="acks=all"):
        cfg.validate()


def test_idempotent_max_inflight():
    cfg = ProducerConfig(enable_idempotence=True, acks=AckMode.ALL, max_in_flight_requests=6)
    with pytest.raises(ValueError, match="max_in_flight_requests"):
        cfg.validate()


def test_valid_config():
    cfg = ProducerConfig(enable_idempotence=True, acks=AckMode.ALL, max_in_flight_requests=5)
    cfg.validate()  # should not raise


# ---- successful delivery ----

def test_send_success(engine, msg):
    report = engine.send(msg, simulate_success=True)
    assert report.succeeded is True
    assert report.status == DeliveryStatus.DELIVERED
    assert report.topic == "order-events"


def test_send_increments_delivered_count(engine, msg):
    engine.send(msg, simulate_success=True)
    assert engine.get_delivered_count() == 1


def test_send_clears_pending(engine, msg):
    engine.send(msg, simulate_success=True)
    assert engine.get_pending_count() == 0


def test_delivery_report_has_offset(engine, msg):
    report = engine.send(msg, simulate_success=True)
    assert report.offset is not None
    assert report.offset >= 0


def test_delivery_report_has_partition(engine, msg):
    report = engine.send(msg, simulate_success=True)
    assert report.partition is not None


# ---- idempotency ----

def test_duplicate_message_not_redelivered(engine, msg):
    r1 = engine.send(msg, simulate_success=True)
    r2 = engine.send(msg, simulate_success=True)
    assert r1.message_id == r2.message_id
    assert engine.get_delivered_count() == 1


def test_is_duplicate_after_send(engine, msg):
    engine.send(msg, simulate_success=True)
    assert engine.is_duplicate(msg.message_id) is True


def test_not_duplicate_before_send(engine, msg):
    assert engine.is_duplicate(msg.message_id) is False


def test_dedup_cache_eviction(engine, msg):
    engine._dedup_ttl_s = 0.001
    engine.send(msg, simulate_success=True)
    import time; time.sleep(0.01)
    assert engine.is_duplicate(msg.message_id) is False


# ---- retry and DLQ ----

def test_send_fails_routes_to_dlq(engine):
    policy = RetryPolicy(max_attempts=2)
    e = MessageReliabilityEngine(retry_policy=policy)
    m = Message(topic="dispatch-events", key="d-1", value={"id": "d-1"})
    report = e.send(m, simulate_success=False)
    assert report.status == DeliveryStatus.DLQ
    assert e.get_dlq_count() == 1


def test_dlq_topic_name(engine):
    policy = RetryPolicy(max_attempts=1, dlq_topic_suffix=".dead")
    e = MessageReliabilityEngine(retry_policy=policy)
    m = Message(topic="order-events", key="x", value={})
    report = e.send(m, simulate_success=False)
    assert ".dead" in report.topic


def test_retry_count_respected():
    policy = RetryPolicy(max_attempts=3)
    e = MessageReliabilityEngine(retry_policy=policy)
    m = Message(topic="test", key="k", value={})
    report = e.send(m, simulate_success=False)
    assert m.attempt_count == 3


def test_send_hook_override(engine):
    attempts = []
    def hook(msg):
        attempts.append(msg.attempt_count)
        return msg.attempt_count >= 2  # succeed on 2nd attempt
    engine.set_send_hook(hook)
    m = Message(topic="test", key="k", value={})
    report = engine.send(m)
    assert report.succeeded is True
    assert len(attempts) == 2


def test_replay_dlq_message():
    policy = RetryPolicy(max_attempts=1)
    e = MessageReliabilityEngine(retry_policy=policy)
    m = Message(topic="order-events", key="y", value={})
    e.send(m, simulate_success=False)
    assert e.get_dlq_count() == 1
    report = e.replay_dlq_message(m.message_id)
    assert report is not None
    assert report.succeeded is True
    assert e.get_dlq_count() == 0


def test_replay_nonexistent_dlq_message(engine):
    result = engine.replay_dlq_message("nonexistent-id")
    assert result is None


def test_clear_dlq():
    policy = RetryPolicy(max_attempts=1)
    e = MessageReliabilityEngine(retry_policy=policy)
    for i in range(3):
        m = Message(topic="t", key=f"k{i}", value={})
        e.send(m, simulate_success=False)
    assert e.clear_dlq() == 3
    assert e.get_dlq_count() == 0


# ---- delivery stats ----

def test_delivery_stats(engine):
    for i in range(5):
        m = Message(topic="t", key=f"k{i}", value={})
        engine.send(m, simulate_success=True)
    stats = engine.get_delivery_stats()
    assert stats["delivered"] == 5
    assert stats["avg_latency_ms"] >= 0


# ---- retry policy ----

def test_backoff_exponential():
    policy = RetryPolicy(initial_backoff_ms=100, backoff_multiplier=2.0, max_backoff_ms=800)
    assert policy.get_backoff_ms(0) == 100
    assert policy.get_backoff_ms(1) == 200
    assert policy.get_backoff_ms(2) == 400
    assert policy.get_backoff_ms(5) == 800  # capped at max


def test_should_retry_within_limit():
    policy = RetryPolicy(max_attempts=3)
    assert policy.should_retry(0) is True
    assert policy.should_retry(2) is True
    assert policy.should_retry(3) is False
