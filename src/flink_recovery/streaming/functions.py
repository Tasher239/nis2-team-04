import json
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

from pyflink.common import Types
from pyflink.datastream import KeyedProcessFunction
from pyflink.datastream.functions import RuntimeContext
from pyflink.datastream.state import ValueStateDescriptor

from flink_recovery.constants import COUNT_STATE, TOTAL_STATE
from flink_recovery.domain.purchases import AggregateRecord


def parse_purchase(line: str) -> tuple[int, int, int]:
    event = json.loads(line)
    return event["event_id"], event["user_id"], event["amount_cents"]


class PurchaseTotalsFunction(KeyedProcessFunction):
    def __init__(self, attempt_path: Path | None = None, event_delay_ms: float = 0) -> None:
        self._attempt_path = attempt_path
        self._event_delay_s = event_delay_ms / 1000

    def open(self, runtime_context: RuntimeContext) -> None:
        self.count = runtime_context.get_state(ValueStateDescriptor(COUNT_STATE, Types.LONG()))
        self.total = runtime_context.get_state(ValueStateDescriptor(TOTAL_STATE, Types.LONG()))
        self.subtask = runtime_context.get_index_of_this_subtask()
        self._attempt_stream = None
        if self._attempt_path is not None:
            self._attempt_path.mkdir(parents=True, exist_ok=True)
            self._attempt_id = uuid.uuid4().hex
            path = self._attempt_path / f"attempt-{self.subtask}-{self._attempt_id}.jsonl"
            self._attempt_stream = path.open("a")

    def close(self) -> None:
        if self._attempt_stream is not None:
            self._attempt_stream.close()

    def process_element(
        self, event: tuple[int, int, int], ctx: KeyedProcessFunction.Context
    ) -> Iterator[str]:
        count = (self.count.value() or 0) + 1
        total = (self.total.value() or 0) + event[2]
        self.count.update(count)
        self.total.update(total)
        if self._event_delay_s:
            time.sleep(self._event_delay_s)
        record = AggregateRecord(
            event_id=event[0],
            user_id=event[1],
            amount_cents=event[2],
            purchase_count=count,
            total_cents=total,
            subtask=self.subtask,
            processed_at_ns=time.time_ns(),
        )
        if self._attempt_stream is not None:
            self._attempt_stream.write(
                json.dumps({**record.model_dump(), "attempt_id": self._attempt_id}) + "\n"
            )
            self._attempt_stream.flush()
        yield record.model_dump_json()
