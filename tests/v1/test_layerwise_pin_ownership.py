# SPDX-License-Identifier: Apache-2.0
"""Regression tests for lookup-pin ownership in layerwise retrieval."""

# Standard
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

# Third Party
import pytest
import torch

# First Party
from lmcache.utils import CacheEngineKey
from lmcache.v1.cache_engine import LMCacheEngine

pytestmark = pytest.mark.no_shared_allocator


class _PinnedMemoryObj:
    def __init__(self, pin_count: int = 1, size: int = 512) -> None:
        self.pin_count = pin_count
        self.ref_count = 1
        self.unpin_calls = 0
        self.size = size

    @property
    def is_pinned(self) -> bool:
        return self.pin_count > 0

    def get_size(self) -> int:
        return self.size

    def unpin(self) -> None:
        self.unpin_calls += 1
        self.pin_count -= 1

    def ref_count_down(self) -> None:
        self.ref_count -= 1


class _LayerRetrieveTask:
    def __init__(self, memory_objs: list[_PinnedMemoryObj]) -> None:
        self._memory_objs = memory_objs

    def result(self) -> list[_PinnedMemoryObj]:
        return self._memory_objs


class _LayerConsumer:
    def __init__(self) -> None:
        self.sent: list[list[_PinnedMemoryObj]] = []

    def __iter__(self) -> "_LayerConsumer":
        return self

    def __next__(self) -> None:
        return None

    def send(self, memory_objs: list[_PinnedMemoryObj]) -> None:
        self.sent.append(memory_objs)


def _run_layerwise_retrieve(
    location: str,
    layer_memory_objs: list[list[_PinnedMemoryObj]],
) -> tuple[MagicMock, dict[CacheEngineKey, _PinnedMemoryObj]]:
    key = CacheEngineKey("test_model", 1, 0, 0, torch.bfloat16)
    layer_keys = key.split_layers(len(layer_memory_objs))
    key_to_obj = {
        layer_key: memory_obj
        for layer_key, memory_objs in zip(layer_keys, layer_memory_objs, strict=True)
        for memory_obj in memory_objs
    }
    tasks = [_LayerRetrieveTask(memory_objs) for memory_objs in layer_memory_objs]
    consumer = _LayerConsumer()

    engine = MagicMock(spec=LMCacheEngine)
    engine.async_loading = False
    engine.is_healthy.return_value = True
    engine.storage_manager = MagicMock()
    engine.storage_manager.contains.return_value = location
    engine.storage_manager.layerwise_batched_get.return_value = iter(tasks)
    engine.gpu_connector = MagicMock()
    engine.gpu_connector.batched_to_gpu.return_value = consumer
    engine.num_layers = len(layer_memory_objs)
    engine.retrieve_locations = [location]
    engine.token_database = SimpleNamespace(
        process_tokens=lambda **kwargs: [(0, 256, key)]
    )
    engine._get_req_id.return_value = "req"
    engine.stats_monitor = MagicMock()
    engine.stats_monitor.on_retrieve_request.return_value = MagicMock()
    engine._is_passive.return_value = False

    with patch("lmcache.v1.cache_engine.assert_layerwise_gpu_connector"):
        list(LMCacheEngine.retrieve_layer(engine, tokens=[0] * 256))

    return engine, key_to_obj


def test_retrieve_layer_preserves_local_cpu_lookup_pins() -> None:
    """Layerwise local-CPU hits leave lookup pins for lookup_unpin()."""
    layer_memory_objs = [[_PinnedMemoryObj()], [_PinnedMemoryObj()]]
    engine, key_to_obj = _run_layerwise_retrieve("LocalCPUBackend", layer_memory_objs)

    for memory_obj in key_to_obj.values():
        assert memory_obj.unpin_calls == 0
        assert memory_obj.pin_count == 1

    engine.lookup_pins = {
        "req": {"LocalCPUBackend": list(key_to_obj.keys())},
    }

    def unpin_keys(keys: list[CacheEngineKey], _locations: list[str]) -> None:
        for key in keys:
            key_to_obj[key].unpin()

    engine.storage_manager.batched_unpin.side_effect = unpin_keys
    LMCacheEngine.lookup_unpin(engine, "req")

    for memory_obj in key_to_obj.values():
        assert memory_obj.unpin_calls == 1
        assert memory_obj.pin_count == 0


def test_retrieve_layer_unpins_disk_staging_objects() -> None:
    """Layerwise disk reads still release their transient staging pins."""
    layer_memory_objs = [[_PinnedMemoryObj()], [_PinnedMemoryObj()]]
    engine, key_to_obj = _run_layerwise_retrieve("LocalDiskBackend", layer_memory_objs)

    for memory_obj in key_to_obj.values():
        assert memory_obj.unpin_calls == 1
        assert memory_obj.pin_count == 0

    assert engine.stats_monitor.update_interval_l0_l1_load_bytes.call_count == 2
    engine.stats_monitor.update_interval_l0_l1_load_bytes.assert_any_call(512)
