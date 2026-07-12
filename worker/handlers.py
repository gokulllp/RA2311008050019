"""
Task handlers, keyed by the `task_name` on a Job. Register your own real
handlers here (send_email, generate_report, resize_image, ...). Each handler
receives the job payload dict and must return a JSON-serializable result, or
raise an exception to trigger the retry/DLQ path.
"""
import random
import time


def send_email(payload: dict) -> dict:
    time.sleep(0.2)
    return {"sent_to": payload.get("to"), "subject": payload.get("subject")}


def generate_report(payload: dict) -> dict:
    time.sleep(0.5)
    return {"report_id": payload.get("report_id"), "rows": random.randint(10, 500)}


def flaky_task(payload: dict) -> dict:
    """Demo task that fails ~50% of the time, useful for exercising retries/DLQ."""
    if random.random() < 0.5:
        raise RuntimeError("Simulated transient failure")
    return {"ok": True}


def noop(payload: dict) -> dict:
    return {"echo": payload}


HANDLERS = {
    "send_email": send_email,
    "generate_report": generate_report,
    "flaky_task": flaky_task,
    "noop": noop,
}


def get_handler(task_name: str):
    handler = HANDLERS.get(task_name)
    if not handler:
        raise KeyError(f"No handler registered for task '{task_name}'. Known: {list(HANDLERS)}")
    return handler
