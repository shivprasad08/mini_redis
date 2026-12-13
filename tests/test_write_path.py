"""WritePath: the commit lock is shared, and the steps run in the documented order."""

import pytest

from miniredis.dispatcher import Dispatcher, pubsub_message_framer
from miniredis.pubsub import PubSub
from miniredis.storage import Store
from miniredis.write_path import Applied, WriteIntent, WritePath


class Recorder:
    def __init__(self, steps):
        self.steps, self.epoch = steps, 1

    async def propagate_write(self, *args, **kwargs):
        self.steps.append("replicate")
        return True

    def last_sequence(self):
        return 7

    def record_primary_applied(self, **kwargs):
        self.steps.append("progress")


class Ledger:
    def __init__(self, steps):
        self.steps = steps

    def append_op(self, **kwargs):
        self.steps.append("log")
        return object()

    async def wait_durable(self, record):
        self.steps.append("durable")


def test_dispatcher_commit_lock_is_the_write_path_lock():
    dispatcher = Dispatcher(Store(), PubSub(pubsub_message_framer))
    assert dispatcher.commit_lock is dispatcher.write_path.lock


@pytest.mark.asyncio
async def test_commit_runs_plan_replicate_log_apply_progress_then_ack():
    steps: list[str] = []
    path = WritePath(Recorder(steps), progress=object())
    path.ledger = Ledger(steps)

    def plan():
        assert path.lock.locked()
        steps.append("plan")
        return WriteIntent("SET", b"k", b"v")

    def apply(intent):
        steps.append("apply")
        return Applied(b"+OK\r\n")

    assert await path.commit(plan, apply) == b"+OK\r\n"
    assert steps == ["plan", "replicate", "log", "apply", "progress", "durable"]
