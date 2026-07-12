"""
Standalone worker process for the distributed job scheduler.

Run multiple copies of this (different machines/containers) against the same
API to get horizontal scaling: each instance polls the API's /workers/claim
endpoint, which atomically hands out disjoint sets of jobs (see
backend/app/services/job_service.py for the SKIP LOCKED claim query), so two
workers can never execute the same job.

Usage:
    API_BASE_URL=http://localhost:8000 API_KEY=<project api key> \
    QUEUES=default,emails CONCURRENCY=8 python3 worker.py
"""
import asyncio
import logging
import os
import signal
import socket
import time
import uuid

import httpx

from handlers import get_handler

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s worker: %(message)s")
logger = logging.getLogger("worker")

API_BASE_URL = os.environ.get("API_BASE_URL", "http://localhost:8000")
API_KEY = os.environ["API_KEY"]
QUEUES = [q.strip() for q in os.environ.get("QUEUES", "default").split(",") if q.strip()]
CONCURRENCY = int(os.environ.get("CONCURRENCY", "5"))
POLL_INTERVAL_SECONDS = float(os.environ.get("POLL_INTERVAL_SECONDS", "1.0"))
HEARTBEAT_INTERVAL_SECONDS = float(os.environ.get("HEARTBEAT_INTERVAL_SECONDS", "10"))
SHUTDOWN_DRAIN_TIMEOUT_SECONDS = float(os.environ.get("SHUTDOWN_DRAIN_TIMEOUT_SECONDS", "30"))


class Worker:
    def __init__(self):
        self.client = httpx.Client(base_url=API_BASE_URL, headers={"X-API-Key": API_KEY}, timeout=10.0)
        self.worker_id: uuid.UUID | None = None
        self.active_tasks: dict[str, asyncio.Task] = {}
        self.shutting_down = False

    # ---------------- lifecycle ----------------

    def register(self):
        resp = self.client.post("/workers/register", json={
            "hostname": socket.gethostname(), "pid": os.getpid(),
            "queues": QUEUES, "concurrency": CONCURRENCY,
        })
        resp.raise_for_status()
        self.worker_id = resp.json()["id"]
        logger.info("Registered as worker %s (queues=%s, concurrency=%d)", self.worker_id, QUEUES, CONCURRENCY)

    def heartbeat(self):
        try:
            self.client.post(f"/workers/{self.worker_id}/heartbeat", json={
                "active_jobs_count": len(self.active_tasks),
            })
        except httpx.HTTPError as e:
            logger.warning("Heartbeat failed: %s", e)

    def deregister(self):
        try:
            self.client.post(f"/workers/{self.worker_id}/shutdown")
        except httpx.HTTPError as e:
            logger.warning("Deregister failed: %s", e)

    # ---------------- claim / execute ----------------

    def claim_jobs(self, max_jobs: int) -> list[dict]:
        resp = self.client.post("/workers/claim", json={
            "worker_id": self.worker_id, "queue_names": QUEUES, "max_jobs": max_jobs,
        })
        resp.raise_for_status()
        return resp.json()

    def report_result(self, execution_id: str, success: bool, result: dict | None = None, error_message: str | None = None):
        self.client.post("/workers/result", json={
            "execution_id": execution_id, "success": success, "result": result, "error_message": error_message,
        })

    async def execute_job(self, job: dict):
        loop = asyncio.get_running_loop()
        execution_id = job["execution_id"]
        task_name = job["task_name"]
        job_id = job["id"]
        logger.info("Executing job %s (task=%s)", job_id, task_name)
        start = time.monotonic()
        try:
            handler = get_handler(task_name)
            # Handlers are sync/blocking; run in a thread so the event loop
            # stays free to poll/heartbeat/claim other jobs concurrently.
            result = await loop.run_in_executor(None, handler, job["payload"])
            await loop.run_in_executor(None, self.report_result, execution_id, True, result, None)
            logger.info("Job %s completed in %.0fms", job_id, (time.monotonic() - start) * 1000)
        except Exception as e:
            logger.exception("Job %s failed", job_id)
            await loop.run_in_executor(None, self.report_result, execution_id, False, None, str(e))
        finally:
            self.active_tasks.pop(job_id, None)

    # ---------------- main loop ----------------

    async def poll_loop(self):
        while not self.shutting_down:
            free_slots = CONCURRENCY - len(self.active_tasks)
            if free_slots > 0:
                try:
                    loop = asyncio.get_running_loop()
                    claimed = await loop.run_in_executor(None, self.claim_jobs, free_slots)
                except httpx.HTTPError as e:
                    logger.warning("Claim request failed: %s", e)
                    claimed = []
                for job in claimed:
                    self.active_tasks[job["id"]] = asyncio.create_task(self.execute_job(job))
            await asyncio.sleep(POLL_INTERVAL_SECONDS)

    async def heartbeat_loop(self):
        while not self.shutting_down:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, self.heartbeat)
            await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)

    async def run(self):
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self.register)

        stop = asyncio.Event()

        def _handle_signal():
            logger.info("Shutdown signal received, draining in-flight jobs...")
            self.shutting_down = True
            stop.set()

        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, _handle_signal)

        poll_task = asyncio.create_task(self.poll_loop())
        hb_task = asyncio.create_task(self.heartbeat_loop())

        await stop.wait()
        poll_task.cancel()
        hb_task.cancel()

        # Graceful drain: wait for in-flight jobs (each already claimed, so
        # dropping them here would just mean the reaper requeues them later
        # anyway -- but draining avoids that extra retry when possible).
        if self.active_tasks:
            logger.info("Waiting up to %ss for %d in-flight job(s)...", SHUTDOWN_DRAIN_TIMEOUT_SECONDS, len(self.active_tasks))
            try:
                await asyncio.wait_for(asyncio.gather(*self.active_tasks.values(), return_exceptions=True), timeout=SHUTDOWN_DRAIN_TIMEOUT_SECONDS)
            except asyncio.TimeoutError:
                logger.warning("Drain timeout exceeded; %d job(s) will be reclaimed by the reaper", len(self.active_tasks))

        await loop.run_in_executor(None, self.deregister)
        logger.info("Worker %s shut down cleanly", self.worker_id)


if __name__ == "__main__":
    asyncio.run(Worker().run())
