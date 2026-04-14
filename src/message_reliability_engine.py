"""
MessageReliabilityEngine — handles producer reliability, idempotent delivery,
dead-letter queue (DLQ) routing, retry policies, and exactly-once semantics
tracking for Kafka messaging at Deliveroo scale.
"""
from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional


class DeliveryStatus(Enum):
    PENDING = "pending"
    DELIVERED = "delivered"
    FAILED = "failed"
    RETRYING = "retrying"
    DLQ = "dlq"


class AckMode(Enum):
    NONE = "0"
    LEADER = "1"
    ALL = "all"


@dataclass
class Message:
    topic: str
    key: Optional[str]
    value: Any
    headers: Dict[str, str] = field(default_factory=dict)
    message_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: float = field(default_factory=time.time)
    attempt_count: int = 0
    status: DeliveryStatus = DeliveryStatus.PENDING
    error: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "message_id": self.message_id,
            "topic": self.topic,
            "key": self.key,
            "headers": self.headers,
            "timestamp": self.timestamp,
            "attempt_count": self.attempt_count,
            "status": self.status.value,
            "error": self.error,
        }


@dataclass
class RetryPolicy:
    max_attempts: int = 3
    initial_backoff_ms: int = 100
    max_backoff_ms: int = 30000
    backoff_multiplier: float = 2.0
    dlq_topic_suffix: str = ".dlq"

    def get_backoff_ms(self, attempt: int) -> int:
        """Calculate exponential backoff in milliseconds."""
        delay = self.initial_backoff_ms * (self.backoff_multiplier ** attempt)
        return min(int(delay), self.max_backoff_ms)

    def should_retry(self, attempt_count: int) -> bool:
        return attempt_count < self.max_attempts

    def get_dlq_topic(self, original_topic: str) -> str:
        return original_topic + self.dlq_topic_suffix


@dataclass
class ProducerConfig:
    acks: AckMode = AckMode.ALL
    enable_idempotence: bool = True
    max_in_flight_requests: int = 5
    compression_type: str = "snappy"
    linger_ms: int = 5
    batch_size_bytes: int = 16384
    retries: int = 2147483647

    def validate(self) -> None:
        if self.enable_idempotence and self.acks != AckMode.ALL:
            raise ValueError("Idempotent producers require acks=all")
        if self.enable_idempotence and self.max_in_flight_requests > 5:
            raise ValueError(
                "Idempotent producers require max_in_flight_requests <= 5"
            )


@dataclass
class DeliveryReport:
    message_id: str
    topic: str
    partition: Optional[int]
    offset: Optional[int]
    status: DeliveryStatus
    latency_ms: float
    attempt_count: int
    error: Optional[str] = None

    @property
    def succeeded(self) -> bool:
        return self.status == DeliveryStatus.DELIVERED


class MessageReliabilityEngine:
    """
    Manages reliable message delivery, idempotent production, retry handling,
    and DLQ routing for Kafka producers. Mirrors Deliveroo's event streaming
    reliability requirements for order and dispatch events.
    """

    def __init__(
        self,
        producer_config: Optional[ProducerConfig] = None,
        retry_policy: Optional[RetryPolicy] = None,
    ):
        self.producer_config = producer_config or ProducerConfig()
        self.retry_policy = retry_policy or RetryPolicy()
        self.producer_config.validate()
        self._pending: Dict[str, Message] = {}
        self._delivered: Dict[str, DeliveryReport] = {}
        self._dlq: List[Message] = []
        self._dedup_cache: Dict[str, float] = {}  # message_id -> timestamp
        self._dedup_ttl_s: float = 300.0
        self._partition_counter: Dict[str, int] = {}
        self._send_hook: Optional[Callable[[Message], bool]] = None

    def set_send_hook(self, hook: Callable[[Message], bool]) -> None:
        """Inject a mock send function for testing."""
        self._send_hook = hook

    # ---- idempotency ----

    def is_duplicate(self, message_id: str) -> bool:
        now = time.time()
        self._evict_dedup_cache(now)
        return message_id in self._dedup_cache

    def _evict_dedup_cache(self, now: float) -> None:
        expired = [
            mid for mid, ts in self._dedup_cache.items()
            if now - ts > self._dedup_ttl_s
        ]
        for mid in expired:
            del self._dedup_cache[mid]

    def _record_dedup(self, message_id: str) -> None:
        self._dedup_cache[message_id] = time.time()

    # ---- partition assignment ----

    def _assign_partition(self, topic: str, partition_count: int) -> int:
        """Round-robin partition assignment."""
        current = self._partition_counter.get(topic, 0)
        self._partition_counter[topic] = (current + 1) % partition_count
        return current

    # ---- message sending ----

    def send(
        self,
        message: Message,
        partition_count: int = 12,
        simulate_success: bool = True,
    ) -> DeliveryReport:
        """
        Send a message with idempotency check and retry handling.
        In production this wraps the actual Kafka producer client.
        """
        if self.is_duplicate(message.message_id):
            # Return existing delivery report for idempotent resend
            if message.message_id in self._delivered:
                return self._delivered[message.message_id]

        start = time.time()
        self._pending[message.message_id] = message

        while True:
            message.attempt_count += 1
            success = self._do_send(message, simulate_success)

            if success:
                self._record_dedup(message.message_id)
                partition = self._assign_partition(message.topic, partition_count)
                report = DeliveryReport(
                    message_id=message.message_id,
                    topic=message.topic,
                    partition=partition,
                    offset=hash(message.message_id) % 1_000_000,
                    status=DeliveryStatus.DELIVERED,
                    latency_ms=(time.time() - start) * 1000,
                    attempt_count=message.attempt_count,
                )
                message.status = DeliveryStatus.DELIVERED
                del self._pending[message.message_id]
                self._delivered[message.message_id] = report
                return report

            # failed
            if not self.retry_policy.should_retry(message.attempt_count):
                # route to DLQ
                dlq_topic = self.retry_policy.get_dlq_topic(message.topic)
                message.status = DeliveryStatus.DLQ
                message.error = "Max retries exceeded"
                self._dlq.append(message)
                del self._pending[message.message_id]
                return DeliveryReport(
                    message_id=message.message_id,
                    topic=dlq_topic,
                    partition=None,
                    offset=None,
                    status=DeliveryStatus.DLQ,
                    latency_ms=(time.time() - start) * 1000,
                    attempt_count=message.attempt_count,
                    error="Max retries exceeded — routed to DLQ",
                )

            message.status = DeliveryStatus.RETRYING

    def _do_send(self, message: Message, simulate_success: bool) -> bool:
        """Simulate or delegate actual Kafka send."""
        if self._send_hook is not None:
            return self._send_hook(message)
        return simulate_success

    # ---- DLQ management ----

    def get_dlq_messages(self) -> List[Message]:
        return list(self._dlq)

    def replay_dlq_message(self, message_id: str) -> Optional[DeliveryReport]:
        """Remove from DLQ and resend."""
        msg = next((m for m in self._dlq if m.message_id == message_id), None)
        if msg is None:
            return None
        self._dlq.remove(msg)
        msg.status = DeliveryStatus.PENDING
        msg.attempt_count = 0
        msg.error = None
        # Clear from dedup cache to allow replay
        self._dedup_cache.pop(message_id, None)
        return self.send(msg, simulate_success=True)

    def clear_dlq(self) -> int:
        count = len(self._dlq)
        self._dlq.clear()
        return count

    # ---- observability ----

    def get_pending_count(self) -> int:
        return len(self._pending)

    def get_delivered_count(self) -> int:
        return len(self._delivered)

    def get_dlq_count(self) -> int:
        return len(self._dlq)

    def get_delivery_stats(self) -> dict:
        delivered = list(self._delivered.values())
        if not delivered:
            avg_latency = 0.0
            p99_latency = 0.0
        else:
            latencies = sorted(r.latency_ms for r in delivered)
            avg_latency = sum(latencies) / len(latencies)
            p99_idx = max(0, int(len(latencies) * 0.99) - 1)
            p99_latency = latencies[p99_idx]
        return {
            "delivered": len(delivered),
            "pending": self.get_pending_count(),
            "dlq": self.get_dlq_count(),
            "avg_latency_ms": round(avg_latency, 2),
            "p99_latency_ms": round(p99_latency, 2),
        }
