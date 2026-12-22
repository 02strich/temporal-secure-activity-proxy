# Example: an untrusted worker run by temporal-secure-activity-proxy.
"""Untrusted worker: runs under temporal-secure-activity-proxy, no server access."""

import asyncio
import logging
import sys
import time
from datetime import timedelta

import nexusrpc.handler

from temporalio import activity
from temporalio.worker import StdioWorker


@activity.defn
async def greet(name: str) -> str:
    print(f"greet({name}) printing to stdout, which must not corrupt frames")
    return f"Hello, {name}!"


@activity.defn
async def slow(seconds: float) -> str:
    for _ in range(int(seconds * 10)):
        activity.heartbeat()
        await asyncio.sleep(0.1)
    return "slow done"


@activity.defn
def hang(_: str) -> str:
    # Ignores cancellation: only the host's hard deadline can stop it.
    time.sleep(3600)
    return "never"


@activity.defn
async def needs_client(_: str) -> str:
    activity.client()
    return "unreachable"


@nexusrpc.service
class EchoService:
    echo: nexusrpc.Operation[str, str]


@nexusrpc.handler.service_handler(service=EchoService)
class EchoHandler:
    @nexusrpc.handler.sync_operation
    async def echo(self, ctx: nexusrpc.handler.StartOperationContext, s: str) -> str:
        return f"echo: {s}"


async def main() -> None:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr)
    from concurrent.futures import ThreadPoolExecutor

    worker = StdioWorker(
        activities=[greet, slow, hang, needs_client],
        nexus_service_handlers=[EchoHandler()],
        activity_executor=ThreadPoolExecutor(4),
        graceful_shutdown_timeout=timedelta(seconds=10),
    )
    await worker.run()
    print("worker exited cleanly", file=sys.stderr)


if __name__ == "__main__":
    asyncio.run(main())
