"""
Tests for StreamProcessingPipeline — filtering, mapping, routing, windowed
aggregation, exactly-once processing, state store, and metrics.
"""
import time
import pytest

from src.stream_processing_pipeline import (
    AggregationResult,
    ProcessingMode,
    PipelineStage,
    StreamEvent,
    StreamProcessingPipeline,
    WindowSpec,
    WindowType,
)


def make_event(event_type="order.placed", topic="order-events", payload=None, event_time=None):
    return StreamEvent(
        event_id=f"evt-{time.time_ns()}",
        event_type=event_type,
        source_topic=topic,
        payload=payload or {"order_id": "123"},
        event_time=event_time or time.time(),
    )


@pytest.fixture
def pipeline():
    return StreamProcessingPipeline("deliveroo-order-pipeline")


# ---- basic processing ----

def test_process_empty_pipeline(pipeline):
    ev = make_event()
    results = pipeline.process(ev)
    assert len(results) == 1
    assert results[0].event_id == ev.event_id


def test_process_sets_processing_time(pipeline):
    ev = make_event()
    pipeline.process(ev)
    assert ev.processing_time is not None


# ---- filter stage ----

def test_filter_passes_matching_event(pipeline):
    pipeline.add_filter("type-filter", lambda e: e.event_type == "order.placed")
    ev = make_event(event_type="order.placed")
    results = pipeline.process(ev)
    assert len(results) == 1


def test_filter_drops_non_matching_event(pipeline):
    pipeline.add_filter("type-filter", lambda e: e.event_type == "order.placed")
    ev = make_event(event_type="order.cancelled")
    results = pipeline.process(ev)
    assert len(results) == 0


def test_filter_metrics_updated(pipeline):
    pipeline.add_filter("type-filter", lambda e: False)
    ev = make_event()
    pipeline.process(ev)
    m = pipeline.get_metrics("type-filter")
    assert m.events_in == 1
    assert m.events_dropped == 1


# ---- map stage ----

def test_map_transforms_event(pipeline):
    def enrich(e):
        e.payload["enriched"] = True
        return e
    pipeline.add_map("enrich", enrich)
    ev = make_event()
    results = pipeline.process(ev)
    assert results[0].payload.get("enriched") is True


def test_map_chain(pipeline):
    pipeline.add_map("step1", lambda e: (setattr(e, "payload", {**e.payload, "step1": True}) or e))
    pipeline.add_map("step2", lambda e: (setattr(e, "payload", {**e.payload, "step2": True}) or e))
    ev = make_event()
    results = pipeline.process(ev)
    assert results[0].payload.get("step1") is True
    assert results[0].payload.get("step2") is True


# ---- routing ----

def test_router_routes_to_topic(pipeline):
    pipeline.add_router("router", lambda e: "dispatch-events" if e.event_type == "order.placed" else None)
    ev = make_event(event_type="order.placed")
    pipeline.process(ev)
    routed = pipeline.get_output_events("dispatch-events")
    assert len(routed) == 1


def test_router_no_route_does_not_add(pipeline):
    pipeline.add_router("router", lambda e: None)
    ev = make_event()
    pipeline.process(ev)
    assert pipeline.get_all_output_topics() == []


def test_clear_output(pipeline):
    pipeline.add_router("router", lambda e: "out-topic")
    ev = make_event()
    pipeline.process(ev)
    count = pipeline.clear_output("out-topic")
    assert count == 1
    assert pipeline.get_output_events("out-topic") == []


# ---- exactly-once processing ----

def test_exactly_once_deduplicates(pipeline):
    p = StreamProcessingPipeline("eo", ProcessingMode.EXACTLY_ONCE)
    ev = make_event()
    p.process(ev)
    results = p.process(ev)  # second time, same event_id
    assert results == []


def test_at_least_once_allows_reprocessing(pipeline):
    ev = make_event()
    r1 = pipeline.process(ev)
    r2 = pipeline.process(ev)
    assert len(r2) == 1


# ---- late event handling ----

def test_late_event_dropped(pipeline):
    ev = make_event(event_time=time.time() - 1000)
    # advance watermark with a recent event first
    recent = make_event(event_time=time.time())
    pipeline.process(recent)
    results = pipeline.process(ev)
    assert results == []


# ---- batch processing ----

def test_process_batch(pipeline):
    events = [make_event() for _ in range(5)]
    results = pipeline.process_batch(events)
    assert len(results) == 5


def test_process_batch_with_filter(pipeline):
    pipeline.add_filter("f", lambda e: e.event_type == "order.placed")
    events = [
        make_event(event_type="order.placed"),
        make_event(event_type="order.cancelled"),
        make_event(event_type="order.placed"),
    ]
    results = pipeline.process_batch(events)
    assert len(results) == 2


# ---- windowed aggregation ----

def test_tumbling_window_aggregation(pipeline):
    now = time.time()
    events = [
        make_event(event_type="order.placed", event_time=now),
        make_event(event_type="order.placed", event_time=now + 10),
        make_event(event_type="order.placed", event_time=now + 3700),  # next window
    ]
    spec = WindowSpec(WindowType.TUMBLING, size_ms=3600_000)
    results = pipeline.window_aggregate(
        events,
        spec,
        key_fn=lambda e: e.event_type,
        agg_fn=lambda evts: len(evts),
    )
    assert len(results) >= 1
    total = sum(r.aggregated_value for r in results)
    assert total == 3


def test_sliding_window_aggregation(pipeline):
    now = time.time()
    events = [make_event(event_time=now + i * 60) for i in range(5)]
    spec = WindowSpec(WindowType.SLIDING, size_ms=180_000, slide_ms=60_000)
    results = pipeline.window_aggregate(
        events, spec, key_fn=lambda e: "all", agg_fn=lambda evts: len(evts)
    )
    assert len(results) >= 1


def test_aggregation_result_fields():
    now = time.time()
    events = [make_event(event_time=now)]
    pipeline = StreamProcessingPipeline("test")
    spec = WindowSpec(WindowType.TUMBLING, size_ms=60_000)
    results = pipeline.window_aggregate(
        events, spec, key_fn=lambda e: "k", agg_fn=lambda evts: sum(1 for _ in evts)
    )
    r = results[0]
    assert r.event_count == 1
    assert r.window_start <= r.window_end
    assert r.group_key == "k"


# ---- state store ----

def test_state_store_put_get(pipeline):
    pipeline.put_state("consumer-offset", 12345)
    assert pipeline.get_state("consumer-offset") == 12345


def test_state_store_default(pipeline):
    assert pipeline.get_state("missing", "default") == "default"


def test_state_store_delete(pipeline):
    pipeline.put_state("k", "v")
    assert pipeline.delete_state("k") is True
    assert pipeline.get_state("k") is None


def test_state_store_delete_missing(pipeline):
    assert pipeline.delete_state("nonexistent") is False


# ---- metrics ----

def test_pipeline_summary(pipeline):
    ev = make_event()
    pipeline.process(ev)
    summary = pipeline.get_pipeline_summary()
    assert summary["pipeline_name"] == "deliveroo-order-pipeline"
    assert summary["total_events_in"] >= 0


def test_watermark_advances(pipeline):
    ev = make_event(event_time=time.time() + 100)
    pipeline.process(ev)
    assert pipeline.get_watermark() >= ev.event_time
