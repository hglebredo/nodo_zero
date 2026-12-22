"""Tests de events_bus.py — fan-out de eventos en vivo."""
from __future__ import annotations

import asyncio

from events_bus import EventBus, create_event_bus


async def test_subscribe_and_emit_fanout():
    """emit() difunde el mismo evento a todos los suscriptores."""
    bus = EventBus()
    q1 = bus.subscribe()
    q2 = bus.subscribe()

    bus.emit({"type": "trace_event", "n": 1})

    assert q1.get_nowait() == {"type": "trace_event", "n": 1}
    assert q2.get_nowait() == {"type": "trace_event", "n": 1}


async def test_unsubscribe_stops_delivery():
    bus = EventBus()
    q1 = bus.subscribe()
    q2 = bus.subscribe()

    bus.unsubscribe(q1)
    bus.emit({"n": 1})

    assert len(bus._subscribers) == 1
    assert q1.empty()
    assert q2.get_nowait() == {"n": 1}


async def test_unsubscribe_unknown_queue_is_silent():
    """unsubscribe() con una cola ajena no lanza (ValueError silenciado)."""
    bus = EventBus()
    other = asyncio.Queue()
    bus.unsubscribe(other)  # no debe explotar
    assert bus._subscribers == []


async def test_emit_without_subscribers_is_noop():
    bus = EventBus()
    bus.emit({"n": 1})  # no lanza


async def test_queue_overflow_drops_oldest():
    """Con la cola saturada se descarta el evento más viejo (no bloquea)."""
    bus = EventBus(maxsize=1)
    q = bus.subscribe()

    bus.emit({"n": 1})
    bus.emit({"n": 2})  # cola llena → saca el 1, mete el 2

    assert q.qsize() == 1
    assert q.get_nowait() == {"n": 2}


async def test_stream_yields_events_and_cleans_up():
    """stream() entrega eventos y se suscribe/desuscribe automáticamente."""
    bus = EventBus()
    stream = bus.stream()

    got = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)  # stream ejecuta subscribe() y queda esperando
    assert len(bus._subscribers) == 1  # suscriptor creado al entrar

    bus.emit({"n": 1})
    assert await got == {"n": 1}


async def test_stream_auto_unsubscribes_on_close():
    bus = EventBus()
    stream = bus.stream()

    got = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)
    bus.emit({"n": 1})
    await got
    assert len(bus._subscribers) == 1  # sigue suscrito tras ceder el turno

    await stream.aclose()
    assert len(bus._subscribers) == 0


async def test_create_event_bus_factory():
    bus = create_event_bus()
    assert isinstance(bus, EventBus)
    assert bus._maxsize == 1024
    assert bus._subscribers == []
