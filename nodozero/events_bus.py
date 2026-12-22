"""events_bus.py - Canal asíncrono de eventos en vivo para observabilidad.

Permite que la capa de auditoría emita eventos (paso a paso del pipeline)
que clientes WebSocket consumen en tiempo real para pintar un timeline
sin polling.

Diseño mínimo:
  - emit(data) hace fan-out a todos los suscriptores async (una cola por cliente).
  - stream() es un iterador async que se suscribe/desuscribe automáticamente.

Sin dependencias nuevas: solo asyncio.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any


class EventBus:
    """Fan-out de eventos a múltiples consumidores async."""

    def __init__(self, maxsize: int = 1024):
        self._maxsize = maxsize
        self._subscribers: list[asyncio.Queue] = []

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=self._maxsize)
        self._subscribers.append(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        try:
            self._subscribers.remove(q)
        except ValueError:
            pass

    def emit(self, data: dict[str, Any]) -> None:
        """Difunde el evento a todos los suscriptores. No bloquea."""
        for q in list(self._subscribers):
            try:
                q.put_nowait(data)
            except asyncio.QueueFull:
                # Cola saturada: descartar el más viejo para no bloquear al emisor.
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
                try:
                    q.put_nowait(data)
                except asyncio.QueueFull:
                    pass

    async def stream(self) -> AsyncIterator[dict[str, Any]]:
        """Iterador async por cliente; se limpia al salir."""
        q = self.subscribe()
        try:
            while True:
                yield await q.get()
        finally:
            self.unsubscribe(q)


def create_event_bus() -> EventBus:
    return EventBus()
