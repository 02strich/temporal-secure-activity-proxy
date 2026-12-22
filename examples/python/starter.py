# Example: starts workflows that call the untrusted worker. Usage: starter.py <run-id> <scenario>...
"""Drives the e2e scenarios against the dev server."""

import asyncio
import sys
from datetime import timedelta

import nexusrpc
from temporalio import workflow
from temporalio.client import Client
from temporalio.common import RetryPolicy
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

TQ = "untrusted"


@nexusrpc.service
class EchoService:
    echo: nexusrpc.Operation[str, str]


@workflow.defn
class Caller:
    @workflow.run
    async def run(self, scenario: str) -> str:
        if scenario == "greet":
            return await workflow.execute_activity(
                "greet", "stdio", task_queue=TQ, start_to_close_timeout=timedelta(seconds=10)
            )
        if scenario == "slow":
            return await workflow.execute_activity(
                "slow", 4.0, task_queue=TQ, start_to_close_timeout=timedelta(seconds=30),
                heartbeat_timeout=timedelta(seconds=2),
            )
        if scenario == "slowlong":
            return await workflow.execute_activity(
                "slow", 8.0, task_queue=TQ, start_to_close_timeout=timedelta(seconds=30),
                heartbeat_timeout=timedelta(seconds=2),
                retry_policy=RetryPolicy(initial_interval=timedelta(milliseconds=200)),
            )
        if scenario == "hang":
            return await workflow.execute_activity(
                "hang", "x", task_queue=TQ, start_to_close_timeout=timedelta(seconds=3),
                retry_policy=RetryPolicy(maximum_attempts=1),
            )
        if scenario == "needs_client":
            return await workflow.execute_activity(
                "needs_client", "x", task_queue=TQ, start_to_close_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(maximum_attempts=1),
            )
        if scenario == "nexus":
            client = workflow.create_nexus_client(service=EchoService, endpoint="untrusted-endpoint")
            return await client.execute_operation(EchoService.echo, "ping")
        raise ValueError(scenario)


async def main() -> None:
    client = await Client.connect("localhost:7233")
    async with Worker(client, task_queue="caller", workflows=[Caller], workflow_runner=UnsandboxedWorkflowRunner()):
        results = await asyncio.gather(
            *[
                client.execute_workflow(Caller.run, s, id=f"e2e-{s}-{sys.argv[1]}", task_queue="caller",
                                        execution_timeout=timedelta(seconds=60))
                for s in sys.argv[2:]
            ],
            return_exceptions=True,
        )
    for s, r in zip(sys.argv[2:], results):
        cause = getattr(r, "cause", None)
        print(f"{s}: {r!r}" + (f"\n   cause: {cause!r}" if cause else ""))


asyncio.run(main())
