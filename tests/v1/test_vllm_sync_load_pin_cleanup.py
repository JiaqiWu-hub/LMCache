# SPDX-License-Identifier: Apache-2.0
"""Check per-request synchronous pin cleanup in the vLLM connector."""

# Standard
from types import SimpleNamespace
from unittest.mock import MagicMock

# Third Party
import pytest
import torch

pytest.importorskip("vllm")

# First Party
from lmcache.integration.vllm.vllm_v1_adapter import (
    LMCacheConnectorMetadata,
    LMCacheConnectorV1Impl,
    LoadSpec,
    ReqMeta,
)
from lmcache.v1.cache_engine import LMCacheEngine

pytestmark = pytest.mark.no_shared_allocator


def _make_connector(
    requests: list[ReqMeta],
    engine: MagicMock,
    loading: str,
) -> LMCacheConnectorV1Impl:
    metadata = LMCacheConnectorMetadata(requests=requests)
    connector = LMCacheConnectorV1Impl.__new__(LMCacheConnectorV1Impl)
    connector._parent = SimpleNamespace(
        _get_connector_metadata=lambda: metadata,
    )
    connector._manager = SimpleNamespace(lmcache_engine=engine)
    connector._stats_monitor = MagicMock()
    connector._lmcache_chunk_size = 4
    connector.device = "cpu"
    connector.kv_caches = {"layer0": torch.zeros(1)}
    connector.async_loading = loading == "async"
    connector.use_layerwise = loading == "layerwise"
    connector.enable_blending = False
    return connector


@pytest.mark.parametrize("loading", ["sync", "async", "layerwise"])
def test_start_load_kv_releases_sync_lookup_pins_before_next_request(
    loading: str,
) -> None:
    """Only non-layerwise synchronous loads release pins in start_load_kv."""
    requests = [
        ReqMeta(
            req_id=req_id,
            token_ids=list(range(4)),
            slot_mapping=torch.arange(4, dtype=torch.long),
            load_spec=LoadSpec(0, 4, True),
        )
        for req_id in ("A", "B")
    ]
    engine = MagicMock(spec=LMCacheEngine)
    engine.retrieve.return_value = torch.ones(4, dtype=torch.bool)
    engine.retrieve_layer.side_effect = [iter([None, None]), iter([None, None])]
    connector = _make_connector(requests, engine, loading)

    connector.start_load_kv(MagicMock(attn_metadata=object()))

    if loading == "layerwise":
        assert engine.retrieve_layer.call_count == 2
        engine.retrieve.assert_not_called()
        engine.lookup_unpin.assert_not_called()
        return

    events = [
        (name, args[0] if name == "lookup_unpin" else kwargs["req_id"])
        for name, args, kwargs in engine.method_calls
    ]
    if loading == "sync":
        assert events == [
            ("retrieve", "A"),
            ("lookup_unpin", "A"),
            ("retrieve", "B"),
            ("lookup_unpin", "B"),
        ]
    else:
        assert events == [("retrieve", "A"), ("retrieve", "B")]
    engine.retrieve_layer.assert_not_called()
