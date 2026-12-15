# SPDX-License-Identifier: Apache-2.0
"""Regression tests for releasing async-loaded memory objects exactly once."""

# Standard
from types import SimpleNamespace
from typing import Any
import asyncio

# Third Party
import pytest
import torch

# First Party
from lmcache.utils import CacheEngineKey
from lmcache.v1.cache_engine import LMCacheEngine
from lmcache.v1.event_manager import EventManager, EventStatus, EventType
from lmcache.v1.storage_backend.storage_manager import StorageManager

CHUNK = 256


class CountingMemoryObj:
    def __init__(self, name: str, ref: int, pin: int, in_cache: bool) -> None:
        self.name = name
        self.ref = ref
        self.pin_count = pin
        self.in_cache = in_cache
        self.went_negative = False
        self.freed = False

    @property
    def is_pinned(self) -> bool:
        return self.pin_count > 0

    def unpin(self) -> None:
        self.pin_count -= 1
        self.went_negative |= self.pin_count < 0

    def ref_count_down(self) -> None:
        self.ref -= 1
        self.went_negative |= self.ref < 0
        if self.ref <= 0 and self.pin_count <= 0:
            self.freed = True

    def get_size(self) -> int:
        return 1


def make_key(chunk_id: int) -> CacheEngineKey:
    return CacheEngineKey("model", 1, 0, chunk_id, torch.bfloat16)


def make_engine(
    event_manager: EventManager,
    storage_manager: StorageManager | None = None,
) -> Any:
    engine: Any = LMCacheEngine.__new__(LMCacheEngine)
    engine.event_manager = event_manager
    engine.async_loading = True
    engine.lookup_pins = {}
    engine.storage_manager = storage_manager
    engine.token_database = SimpleNamespace(
        process_tokens=lambda tokens, mask, request_configs: [
            (i * CHUNK, (i + 1) * CHUNK, make_key(i))
            for i in range(len(tokens) // CHUNK)
        ]
    )
    return engine


def add_done_loading_event(
    event_manager: EventManager,
    req_id: str,
    result: list[list[tuple[CacheEngineKey, CountingMemoryObj]]],
) -> None:
    loop = asyncio.new_event_loop()
    try:
        future = loop.create_future()
        future.set_result(result)
        event_manager.add_event(EventType.LOADING, req_id, future)
        event_manager.update_event_status(
            EventType.LOADING, req_id, EventStatus.DONE
        )
    finally:
        loop.close()


def retrieve_without_gpu(engine: Any, num_chunks: int, req_id: str) -> None:
    tokens = list(range(num_chunks * CHUNK))
    ret_mask = torch.zeros(len(tokens), dtype=torch.bool)
    chunks, _ = engine._async_process_tokens_internal(
        tokens, None, ret_mask, req_id=req_id
    )
    for _, memory_obj, _, _ in chunks:
        if memory_obj.is_pinned:
            memory_obj.unpin()
        memory_obj.ref_count_down()


def assert_released_once(
    memory_objs: list[CountingMemoryObj],
) -> None:
    for memory_obj in memory_objs:
        assert not memory_obj.went_negative, memory_obj.name
        if memory_obj.in_cache:
            assert (memory_obj.ref, memory_obj.pin_count, memory_obj.freed) == (
                1,
                0,
                False,
            )
        else:
            assert (memory_obj.ref, memory_obj.pin_count, memory_obj.freed) == (
                0,
                0,
                True,
            )


@pytest.mark.parametrize(
    ("name", "ref_count", "in_cache", "expected_ref", "expected_freed"),
    [
        ("disk_staging", 1, False, 0, True),
        ("local_cpu", 2, True, 1, False),
    ],
)
def test_retrieved_objects_are_released_once(
    name: str,
    ref_count: int,
    in_cache: bool,
    expected_ref: int,
    expected_freed: bool,
) -> None:
    event_manager = EventManager()
    memory_obj = CountingMemoryObj(name, ref_count, 1, in_cache)
    add_done_loading_event(
        event_manager,
        "req",
        [[(make_key(0), memory_obj)]],
    )
    engine = make_engine(event_manager)

    retrieve_without_gpu(engine, 1, "req")
    engine.lookup_unpin("req")

    assert not memory_obj.went_negative
    assert (memory_obj.ref, memory_obj.pin_count, memory_obj.freed) == (
        expected_ref,
        0,
        expected_freed,
    )
    assert (
        event_manager.get_event_status(EventType.LOADING, "req")
        == EventStatus.NOT_FOUND
    )


def test_unused_prefetched_objects_return_pin_and_ref() -> None:
    event_manager = EventManager()
    used = CountingMemoryObj("used", 1, 1, False)
    unused = CountingMemoryObj("unused", 1, 1, False)
    add_done_loading_event(
        event_manager,
        "req",
        [[(make_key(0), used)], [(make_key(1), unused)]],
    )
    engine = make_engine(event_manager)

    retrieve_without_gpu(engine, 1, "req")
    engine.lookup_unpin("req")

    assert_released_once([used, unused])


def test_never_retrieved_prefetch_is_released_by_cleanup() -> None:
    event_manager = EventManager()
    memory_obj = CountingMemoryObj("aborted", 1, 1, False)
    add_done_loading_event(
        event_manager,
        "req",
        [[(make_key(0), memory_obj)]],
    )
    engine = make_engine(event_manager)

    engine.lookup_unpin("req")

    assert_released_once([memory_obj])


def test_prefetch_gap_releases_dropped_objects_once() -> None:
    event_manager = EventManager()
    used = CountingMemoryObj("used", 1, 1, False)
    dropped = CountingMemoryObj("dropped", 1, 1, False)
    res = [
        [(make_key(0), used)],
        [(make_key(1), dropped)],
    ]
    loop = asyncio.new_event_loop()
    try:
        future = loop.create_future()
        future.set_result(res)
        event_manager.add_event(EventType.LOADING, "req", future)
        storage_manager: Any = StorageManager.__new__(StorageManager)
        storage_manager.event_manager = event_manager
        storage_manager.async_lookup_server = SimpleNamespace(
            send_response_to_scheduler=lambda *args: None
        )
        storage_manager.prefetch_all_done_callback(
            future,
            "req",
            [0, CHUNK, 2 * CHUNK],
            [1, 1],
        )
    finally:
        loop.close()

    engine = make_engine(event_manager, storage_manager)
    retrieve_without_gpu(engine, 1, "req")
    engine.lookup_unpin("req")

    assert_released_once([used, dropped])
