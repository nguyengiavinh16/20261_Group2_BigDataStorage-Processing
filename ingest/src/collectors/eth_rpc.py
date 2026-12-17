"""Ethereum ERC-20 Transfer logs + newHeads via public RPC WebSocket (ING-10, phase P3).

- eth_subscribe "logs" with filter {address: [tracked token contracts], topics: [TRANSFER_TOPIC]}
- eth_subscribe "newHeads" so the normalizer can compute block confirmations and block timestamps
- logs carry `removed: true` on chain reorg -> kept untouched; normalizer emits status="retracted"
- `native_symbol` is null on RawEnvelope v1 for on-chain messages; Kafka key is lowercase
  token_address for transfer logs and the synthetic sentinel `"new_head"` for newHeads
  (newHeads is chain-wide rather than per-token, so `"new_head"` preserves order among head
  notifications on one partition; transfer logs use their own token_address partitions).
"""

from collectors.base import BaseCollector

# keccak256("Transfer(address,address,uint256)")
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


class EthRpcCollector(BaseCollector):
    source = "eth_rpc"
    channel = "transfer_log"

    def url(self) -> str:
        return self.cfg["ws_url"]

    def subscribe_messages(self) -> list[dict]:
        contracts = [addr.lower() for addr in self.native_symbols]
        return [
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_subscribe",
                "params": ["logs", {"address": contracts, "topics": [TRANSFER_TOPIC]}],
            },
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "eth_subscribe",
                "params": ["newHeads"],
            },
        ]

    def subscription_error(self, msg: dict) -> str | None:
        if msg.get("error") is not None:
            return f"eth_rpc error id={msg.get('id')} error={msg.get('error')}"
        return None

    def is_data_message(self, msg: dict) -> bool:
        if msg.get("method") != "eth_subscription":
            return False
        params = msg.get("params")
        if not isinstance(params, dict) or not isinstance(params.get("result"), dict):
            return False
        res = params["result"]
        if res.get("removed") is True:
            self.log.warning(
                f"eth reorg removed=true tx={res.get('transactionHash')} logIndex={res.get('logIndex')}"
            )
        return True

    def channel_of(self, msg: dict) -> str:
        res = msg.get("params", {}).get("result", {})
        if "parentHash" in res and "topics" not in res:
            return "new_head"
        return "transfer_log"

    def native_symbol_of(self, msg: dict) -> str | None:
        return None

    def kafka_key_of(self, msg: dict) -> str | None:
        res = msg.get("params", {}).get("result", {})
        addr = res.get("address")
        if addr:
            return str(addr).lower()
        if self.channel_of(msg) == "new_head":
            return "new_head"
        return None
