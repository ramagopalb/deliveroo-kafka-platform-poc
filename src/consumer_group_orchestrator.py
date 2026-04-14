"""
ConsumerGroupOrchestrator — manages Kafka consumer groups, offset tracking,
lag calculation, rebalance handling, and consumer health monitoring.
Mirrors Deliveroo's consumer group management for order dispatch events.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Set


class ConsumerGroupState(Enum):
    STABLE = "Stable"
    REBALANCING = "PreparingRebalance"
    COMPLETING_REBALANCE = "CompletingRebalance"
    DEAD = "Dead"
    EMPTY = "Empty"


class OffsetResetPolicy(Enum):
    EARLIEST = "earliest"
    LATEST = "latest"
    NONE = "none"


@dataclass
class PartitionOffset:
    topic: str
    partition: int
    committed_offset: int
    log_end_offset: int

    @property
    def lag(self) -> int:
        return max(0, self.log_end_offset - self.committed_offset)

    @property
    def is_caught_up(self) -> bool:
        return self.lag == 0


@dataclass
class ConsumerMember:
    member_id: str
    client_id: str
    host: str
    assigned_partitions: Dict[str, List[int]] = field(default_factory=dict)
    last_heartbeat: float = field(default_factory=time.time)
    session_timeout_ms: int = 45000

    @property
    def is_alive(self) -> bool:
        elapsed_ms = (time.time() - self.last_heartbeat) * 1000
        return elapsed_ms < self.session_timeout_ms

    def heartbeat(self) -> None:
        self.last_heartbeat = time.time()


@dataclass
class ConsumerGroupConfig:
    group_id: str
    topics: List[str]
    offset_reset_policy: OffsetResetPolicy = OffsetResetPolicy.LATEST
    session_timeout_ms: int = 45000
    heartbeat_interval_ms: int = 3000
    max_poll_interval_ms: int = 300000
    enable_auto_commit: bool = False
    owner_team: str = "platform"


@dataclass
class LagReport:
    group_id: str
    timestamp: float
    total_lag: int
    per_partition: List[PartitionOffset]
    is_healthy: bool
    lag_threshold: int

    @property
    def lagging_partitions(self) -> List[PartitionOffset]:
        return [p for p in self.per_partition if p.lag > 0]

    def to_dict(self) -> dict:
        return {
            "group_id": self.group_id,
            "timestamp": self.timestamp,
            "total_lag": self.total_lag,
            "is_healthy": self.is_healthy,
            "lagging_partitions": len(self.lagging_partitions),
            "lag_threshold": self.lag_threshold,
        }


class ConsumerGroupOrchestrator:
    """
    Orchestrates consumer group lifecycle, offset management, lag monitoring,
    and rebalance coordination across Deliveroo's Kafka consumers.
    """

    LAG_ALERT_THRESHOLD = 10_000

    def __init__(self):
        self._groups: Dict[str, ConsumerGroupConfig] = {}
        self._group_states: Dict[str, ConsumerGroupState] = {}
        self._members: Dict[str, Dict[str, ConsumerMember]] = {}
        self._offsets: Dict[str, Dict[str, PartitionOffset]] = {}
        # topic -> partition -> log_end_offset
        self._log_end_offsets: Dict[str, Dict[int, int]] = {}

    # ---- group management ----

    def register_group(self, config: ConsumerGroupConfig) -> bool:
        if config.group_id in self._groups:
            return False
        self._groups[config.group_id] = config
        self._group_states[config.group_id] = ConsumerGroupState.EMPTY
        self._members[config.group_id] = {}
        self._offsets[config.group_id] = {}
        return True

    def get_group(self, group_id: str) -> Optional[ConsumerGroupConfig]:
        return self._groups.get(group_id)

    def list_groups(self) -> List[str]:
        return list(self._groups.keys())

    def delete_group(self, group_id: str) -> bool:
        if group_id not in self._groups:
            return False
        del self._groups[group_id]
        del self._group_states[group_id]
        del self._members[group_id]
        del self._offsets[group_id]
        return True

    def get_group_state(self, group_id: str) -> Optional[ConsumerGroupState]:
        return self._group_states.get(group_id)

    # ---- member management ----

    def join_group(self, group_id: str, member: ConsumerMember) -> bool:
        if group_id not in self._groups:
            raise ValueError(f"Group '{group_id}' not registered")
        self._members[group_id][member.member_id] = member
        self._group_states[group_id] = ConsumerGroupState.REBALANCING
        return True

    def leave_group(self, group_id: str, member_id: str) -> bool:
        group_members = self._members.get(group_id, {})
        if member_id not in group_members:
            return False
        del group_members[member_id]
        if not group_members:
            self._group_states[group_id] = ConsumerGroupState.EMPTY
        else:
            self._group_states[group_id] = ConsumerGroupState.REBALANCING
        return True

    def complete_rebalance(self, group_id: str) -> bool:
        if group_id not in self._groups:
            return False
        alive_members = [
            m for m in self._members[group_id].values() if m.is_alive
        ]
        if not alive_members:
            self._group_states[group_id] = ConsumerGroupState.EMPTY
            return False
        self._group_states[group_id] = ConsumerGroupState.STABLE
        return True

    def get_group_members(self, group_id: str) -> List[ConsumerMember]:
        return list(self._members.get(group_id, {}).values())

    def get_alive_members(self, group_id: str) -> List[ConsumerMember]:
        return [m for m in self.get_group_members(group_id) if m.is_alive]

    def heartbeat(self, group_id: str, member_id: str) -> bool:
        member = self._members.get(group_id, {}).get(member_id)
        if member is None:
            return False
        member.heartbeat()
        return True

    # ---- offset management ----

    def set_log_end_offset(
        self, topic: str, partition: int, offset: int
    ) -> None:
        self._log_end_offsets.setdefault(topic, {})[partition] = offset

    def commit_offset(
        self, group_id: str, topic: str, partition: int, offset: int
    ) -> bool:
        if group_id not in self._groups:
            return False
        key = f"{topic}:{partition}"
        log_end = self._log_end_offsets.get(topic, {}).get(partition, offset)
        self._offsets[group_id][key] = PartitionOffset(
            topic=topic,
            partition=partition,
            committed_offset=offset,
            log_end_offset=log_end,
        )
        return True

    def get_committed_offset(
        self, group_id: str, topic: str, partition: int
    ) -> Optional[int]:
        key = f"{topic}:{partition}"
        po = self._offsets.get(group_id, {}).get(key)
        return po.committed_offset if po else None

    def reset_offsets(
        self,
        group_id: str,
        topic: str,
        partitions: List[int],
        policy: OffsetResetPolicy,
        earliest_offset: int = 0,
    ) -> int:
        """Reset offsets for a group/topic. Returns number of partitions reset."""
        if group_id not in self._groups:
            raise ValueError(f"Group '{group_id}' not found")
        state = self._group_states.get(group_id)
        if state == ConsumerGroupState.STABLE:
            raise ValueError(
                "Cannot reset offsets while group is active (Stable)"
            )
        count = 0
        for part in partitions:
            if policy == OffsetResetPolicy.EARLIEST:
                new_offset = earliest_offset
            elif policy == OffsetResetPolicy.LATEST:
                new_offset = self._log_end_offsets.get(topic, {}).get(part, 0)
            else:
                raise ValueError(f"Unsupported reset policy: {policy}")
            self.commit_offset(group_id, topic, part, new_offset)
            count += 1
        return count

    # ---- lag calculation ----

    def calculate_lag(
        self,
        group_id: str,
        lag_threshold: Optional[int] = None,
    ) -> LagReport:
        if lag_threshold is None:
            lag_threshold = self.LAG_ALERT_THRESHOLD
        offsets = list(self._offsets.get(group_id, {}).values())

        # Refresh log end offsets
        for po in offsets:
            leo = self._log_end_offsets.get(po.topic, {}).get(po.partition)
            if leo is not None:
                po.log_end_offset = leo

        total_lag = sum(po.lag for po in offsets)
        is_healthy = total_lag <= lag_threshold

        return LagReport(
            group_id=group_id,
            timestamp=time.time(),
            total_lag=total_lag,
            per_partition=offsets,
            is_healthy=is_healthy,
            lag_threshold=lag_threshold,
        )

    def get_all_group_lags(self) -> Dict[str, int]:
        return {
            gid: self.calculate_lag(gid).total_lag
            for gid in self._groups
        }

    def identify_lagging_groups(self, threshold: Optional[int] = None) -> List[str]:
        if threshold is None:
            threshold = self.LAG_ALERT_THRESHOLD
        return [
            gid for gid, lag in self.get_all_group_lags().items()
            if lag > threshold
        ]

    # ---- partition assignment (round-robin) ----

    def assign_partitions(
        self,
        group_id: str,
        topic: str,
        partition_count: int,
    ) -> Dict[str, List[int]]:
        """Assign topic partitions to alive group members (round-robin)."""
        members = self.get_alive_members(group_id)
        if not members:
            return {}
        assignment: Dict[str, List[int]] = {m.member_id: [] for m in members}
        for i in range(partition_count):
            member = members[i % len(members)]
            assignment[member.member_id].append(i)
            member.assigned_partitions.setdefault(topic, []).append(i)
        return assignment

    # ---- observability ----

    def get_group_summary(self, group_id: str) -> dict:
        config = self._groups.get(group_id)
        if config is None:
            return {}
        lag_report = self.calculate_lag(group_id)
        state_val = self._group_states.get(group_id)
        return {
            "group_id": group_id,
            "state": state_val.value if state_val is not None else "Unknown",
            "member_count": len(self.get_group_members(group_id)),
            "alive_member_count": len(self.get_alive_members(group_id)),
            "topics": config.topics,
            "total_lag": lag_report.total_lag,
            "is_healthy": lag_report.is_healthy,
            "owner_team": config.owner_team,
        }
