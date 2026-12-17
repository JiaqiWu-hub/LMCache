# SPDX-License-Identifier: Apache-2.0
"""Tests for in-process GPU/host and local-disk bandwidth counters."""

# Standard
from unittest.mock import MagicMock, patch

# Third Party
import pytest
import torch

# First Party
from lmcache.utils import CacheEngineKey
from lmcache.v1.cache_engine import LMCacheEngine

pytestmark = pytest.mark.no_shared_allocator


def _make_key() -> CacheEngineKey:
    return CacheEngineKey("test_model", 1, 0, 0, torch.bfloat16)


def _make_store_engine(memory_obj_size: int, num_layers: int = 1) -> MagicMock:
    engine = MagicMock(spec=LMCacheEngine)
    engine.is_healthy.return_value = True
    engine._is_passive.return_value = False
    engine.is_frozen.return_value = False
    engine.kv_events_enabled = False
    engine.remove_after_retrieve = False
    engine.store_location = "LocalCPUBackend"
    engine.retrieve_locations = []
    engine._get_req_id.return_value = "req"
    engine.config = MagicMock()
    engine.config.get_extra_config_value.return_value = False
    engine.metadata = MagicMock()
    engine.fmt = MagicMock()

    memory_objs = []
    for _ in range(num_layers):
        memory_obj = MagicMock()
        memory_obj.get_size.return_value = memory_obj_size
        memory_objs.append(memory_obj)

    engine.storage_manager = MagicMock()
    engine.storage_manager.allocate.return_value = memory_objs[0]
    engine.storage_manager.batched_allocate.return_value = memory_objs

    engine.gpu_connector = MagicMock()
    engine.gpu_connector.get_shape.return_value = torch.Size([2, 256, 8, 128])

    engine.stats_monitor = MagicMock()
    store_stats = MagicMock()
    store_stats.time_to_store.return_value = 0.1
    store_stats.process_tokens_time = 0.01
    store_stats.from_gpu_time = 0.02
    store_stats.put_time = 0.03
    engine.stats_monitor.on_store_request.return_value = store_stats
    return engine


def test_store_records_l0_l1_store_bytes() -> None:
    key = _make_key()
    engine = _make_store_engine(memory_obj_size=1024)
    engine.token_database = MagicMock()
    engine.token_database.process_tokens.return_value = [(0, 1, key)]

    LMCacheEngine.store(engine, tokens=[1], req_id="req")

    engine.stats_monitor.update_interval_l0_l1_store_bytes.assert_called_once_with(1024)


def test_store_layer_records_l0_l1_store_bytes_per_layer() -> None:
    key = _make_key()
    engine = _make_store_engine(memory_obj_size=512, num_layers=2)
    engine.num_layers = 2
    engine.storage_manager.contains.return_value = False
    engine.token_database = MagicMock()
    engine.token_database.process_tokens.return_value = [(0, 256, key)]

    def layer_store_generator():
        for _ in range(engine.num_layers + 1):
            yield

    engine.gpu_connector.batched_from_gpu.return_value = layer_store_generator()

    with patch("lmcache.v1.cache_engine.assert_layerwise_gpu_connector"):
        list(LMCacheEngine.store_layer(engine, tokens=[0] * 256))

    calls = engine.stats_monitor.update_interval_l0_l1_store_bytes.call_args_list
    assert [call.args[0] for call in calls] == [512, 512]
