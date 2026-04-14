"""
StreamProcessingPipeline — event stream processing with windowing, aggregation,
filtering, routing, and exactly-once state management for Deliveroo-scale
real-time order and dispatch event streams.
"""
from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Tuple


class WindowType(Enum):
    TUMBLING = "tumbling"
    SLIDING = "sliding"
    SESSION = "session"


class ProcessingMode(Enum):
    AT_LEAST_ONCE = "at_least_once"
    EXACTLY_ONCE = "exactly_once"


@dataclass
class StreamEvent:
    event_id: str
    event_type: str
    source_topic: str
    payload: Dict[str, Any]
    event_time: float = field(default_factory=time.time)
    processing_time: Optional[float] = None
    partition: int = 0
    offset: int = 0

    def is_late(self, watermark: float) -> bool:
        return self.event_time < watermark


@dataclass
class WindowSpec:
    window_type: WindowType
    size_ms: int
    slide_ms: Optional[int] = None  # for SLIDING windows
    gap_ms: Optional[int] = None    # for SESSION windows

    def get_window_key(self, event_time: float) -> Tuple[float, float]:
        if self.window_type == WindowType.TUMBLING:
            start = (event_time // (self.size_ms / 1000)) * (self.size_ms / 1000)
            return (start, start + self.size_ms / 1000)
        elif self.window_type == WindowType.SLIDING:
            slide = (self.slide_ms or self.size_ms) / 1000
            start = (event_time // slide) * slide
            return (start, start + self.size_ms / 1000)
        else:
            # SESSION: single-event window boundary
            return (event_time, event_time + (self.gap_ms or self.size_ms) / 1000)


@dataclass
class AggregationResult:
    window_start: float
    window_end: float
    event_count: int
    aggregated_value: Any
    group_key: Optional[str] = None


@dataclass
class PipelineStage:
    name: str
    stage_type: str  # "filter", "map", "aggregate", "route", "sink"
    processor: Callable[[StreamEvent], Optional[StreamEvent]]
    output_topic: Optional[str] = None


@dataclass
class PipelineMetrics:
    stage_name: str
    events_in: int = 0
    events_out: int = 0
    events_dropped: int = 0
    events_errored: int = 0
    total_processing_ms: float = 0.0

    @property
    def avg_processing_ms(self) -> float:
        if self.events_in == 0:
            return 0.0
        return self.total_processing_ms / self.events_in

    @property
    def drop_rate(self) -> float:
        if self.events_in == 0:
            return 0.0
        return self.events_dropped / self.events_in


class StreamProcessingPipeline:
    """
    Real-time stream processing pipeline for Kafka events. Supports
    filtering, transformation, windowed aggregation, and multi-topic routing.
    Designed for Deliveroo order dispatch and rider location event streams.
    """

    DEFAULT_LATE_ARRIVAL_TOLERANCE_S = 30.0

    def __init__(
        self,
        pipeline_name: str,
        processing_mode: ProcessingMode = ProcessingMode.AT_LEAST_ONCE,
        late_arrival_tolerance_s: float = DEFAULT_LATE_ARRIVAL_TOLERANCE_S,
    ):
        self.pipeline_name = pipeline_name
        self.processing_mode = processing_mode
        self.late_arrival_tolerance_s = late_arrival_tolerance_s
        self._stages: List[PipelineStage] = []
        self._metrics: Dict[str, PipelineMetrics] = {}
        self._state_store: Dict[str, Any] = {}
        self._watermark: float = 0.0
        self._processed_ids: Dict[str, float] = {}  # for exactly-once
        self._window_store: Dict[str, Dict[Tuple[float, float], List[StreamEvent]]] = defaultdict(dict)
        self._output_topics: Dict[str, List[StreamEvent]] = defaultdict(list)

    # ---- pipeline construction ----

    def add_stage(self, stage: PipelineStage) -> "StreamProcessingPipeline":
        self._stages.append(stage)
        self._metrics[stage.name] = PipelineMetrics(stage_name=stage.name)
        return self

    def add_filter(
        self,
        name: str,
        predicate: Callable[[StreamEvent], bool],
        output_topic: Optional[str] = None,
    ) -> "StreamProcessingPipeline":
        def _filter(event: StreamEvent) -> Optional[StreamEvent]:
            return event if predicate(event) else None
        return self.add_stage(PipelineStage(name, "filter", _filter, output_topic))

    def add_map(
        self,
        name: str,
        transform: Callable[[StreamEvent], StreamEvent],
        output_topic: Optional[str] = None,
    ) -> "StreamProcessingPipeline":
        return self.add_stage(PipelineStage(name, "map", transform, output_topic))

    def add_router(
        self,
        name: str,
        routing_fn: Callable[[StreamEvent], Optional[str]],
    ) -> "StreamProcessingPipeline":
        def _route(event: StreamEvent) -> Optional[StreamEvent]:
            topic = routing_fn(event)
            if topic:
                event_copy = StreamEvent(
                    event_id=event.event_id,
                    event_type=event.event_type,
                    source_topic=event.source_topic,
                    payload=dict(event.payload),
                    event_time=event.event_time,
                    processing_time=event.processing_time,
                    partition=event.partition,
                    offset=event.offset,
                )
                self._output_topics[topic].append(event_copy)
            return event
        return self.add_stage(PipelineStage(name, "route", _route))

    # ---- event processing ----

    def process(self, event: StreamEvent) -> List[StreamEvent]:
        """
        Run event through all pipeline stages. Returns list of output events.
        """
        if self.processing_mode == ProcessingMode.EXACTLY_ONCE:
            if event.event_id in self._processed_ids:
                return []  # deduplicate
            self._processed_ids[event.event_id] = time.time()

        self._advance_watermark(event.event_time)

        if event.is_late(self._watermark - self.late_arrival_tolerance_s):
            return []  # drop truly late events

        event.processing_time = time.time()
        current: Optional[StreamEvent] = event
        outputs: List[StreamEvent] = []

        for stage in self._stages:
            metrics = self._metrics[stage.name]
            if current is None:
                break
            metrics.events_in += 1
            start = time.time()
            try:
                result = stage.processor(current)
                metrics.total_processing_ms += (time.time() - start) * 1000
                if result is None:
                    metrics.events_dropped += 1
                    current = None
                else:
                    metrics.events_out += 1
                    current = result
                    if stage.output_topic:
                        self._output_topics[stage.output_topic].append(current)
                        outputs.append(current)
            except Exception as exc:
                metrics.events_errored += 1
                current = None

        if current is not None:
            outputs.append(current)

        return outputs

    def process_batch(
        self, events: List[StreamEvent]
    ) -> List[StreamEvent]:
        results = []
        for ev in events:
            results.extend(self.process(ev))
        return results

    # ---- windowed aggregation ----

    def _advance_watermark(self, event_time: float) -> None:
        if event_time > self._watermark:
            self._watermark = event_time

    def window_aggregate(
        self,
        events: List[StreamEvent],
        window_spec: WindowSpec,
        key_fn: Callable[[StreamEvent], str],
        agg_fn: Callable[[List[StreamEvent]], Any],
    ) -> List[AggregationResult]:
        """
        Aggregate events into windows using the provided key and aggregation
        functions. Returns one result per (key, window) combination.
        """
        buckets: Dict[Tuple[str, Tuple[float, float]], List[StreamEvent]] = defaultdict(list)
        for ev in events:
            key = key_fn(ev)
            window = window_spec.get_window_key(ev.event_time)
            buckets[(key, window)].append(ev)

        results = []
        for (key, window), bucket_events in buckets.items():
            results.append(
                AggregationResult(
                    window_start=window[0],
                    window_end=window[1],
                    event_count=len(bucket_events),
                    aggregated_value=agg_fn(bucket_events),
                    group_key=key,
                )
            )
        return results

    # ---- state store ----

    def put_state(self, key: str, value: Any) -> None:
        self._state_store[key] = value

    def get_state(self, key: str, default: Any = None) -> Any:
        return self._state_store.get(key, default)

    def delete_state(self, key: str) -> bool:
        if key not in self._state_store:
            return False
        del self._state_store[key]
        return True

    # ---- output / sink ----

    def get_output_events(self, topic: str) -> List[StreamEvent]:
        return list(self._output_topics.get(topic, []))

    def get_all_output_topics(self) -> List[str]:
        return list(self._output_topics.keys())

    def clear_output(self, topic: str) -> int:
        events = self._output_topics.pop(topic, [])
        return len(events)

    # ---- metrics ----

    def get_metrics(self, stage_name: str) -> Optional[PipelineMetrics]:
        return self._metrics.get(stage_name)

    def get_all_metrics(self) -> Dict[str, PipelineMetrics]:
        return dict(self._metrics)

    def get_watermark(self) -> float:
        return self._watermark

    def get_pipeline_summary(self) -> dict:
        total_in = sum(m.events_in for m in self._metrics.values())
        total_out = sum(m.events_out for m in self._metrics.values())
        total_dropped = sum(m.events_dropped for m in self._metrics.values())
        return {
            "pipeline_name": self.pipeline_name,
            "mode": self.processing_mode.value,
            "stage_count": len(self._stages),
            "total_events_in": total_in,
            "total_events_out": total_out,
            "total_events_dropped": total_dropped,
            "watermark": self._watermark,
            "state_keys": len(self._state_store),
        }
