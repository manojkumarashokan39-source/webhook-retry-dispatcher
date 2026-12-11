import hashlib
import hmac
import json
from dataclasses import dataclass
from typing import Callable
from dispatcher.rate_limiter import SlidingWindowRateLimiter


@dataclass
class WebhookEvent:
    event_id: str
    endpoint_url: str
    payload: dict
    attempt: int = 0
    next_retry_at: float = 0.0
    status: str = "PENDING"
    last_error: str | None = None


@dataclass
class DeliveryResponse:
    status_code: int
    body: str = ""


class WebhookDispatcher:
    def __init__(self, signing_secret: str, transport: Callable, rate_limiter: SlidingWindowRateLimiter, max_attempts: int = 4, base_backoff_seconds: float = 2.0):
        self.signing_secret = signing_secret.encode("utf-8")
        self.transport = transport
        self.rate_limiter = rate_limiter
        self.max_attempts = max_attempts
        self.base_backoff_seconds = base_backoff_seconds
        self.queue: list[WebhookEvent] = []
        self.dead_letter_queue: list[WebhookEvent] = []

    def sign_payload(self, timestamp: int, payload: dict) -> str:
        raw = f"{timestamp}.{json.dumps(payload, sort_keys=True)}".encode("utf-8")
        digest = hmac.new(self.signing_secret, raw, hashlib.sha256).hexdigest()
        return f"t={timestamp},v1={digest}"

    def enqueue(self, event: WebhookEvent) -> None:
        self.queue.append(event)

    def process_due_events(self, current_time: float) -> None:
        remaining = []
        for event in self.queue:
            if event.next_retry_at > current_time:
                remaining.append(event)
                continue
            if not self.rate_limiter.allow(event.endpoint_url, current_time):
                event.next_retry_at = current_time + 1.0
                remaining.append(event)
                continue
            event.attempt += 1
            headers = {"X-Webhook-Signature": self.sign_payload(int(current_time), event.payload), "X-Event-Id": event.event_id}
            res = self.transport(event.endpoint_url, event.payload, headers)
            if 200 <= res.status_code < 300:
                event.status = "DELIVERED"
            elif 400 <= res.status_code < 500 and res.status_code != 429:
                event.status = "DEAD_LETTER"
                self.dead_letter_queue.append(event)
            else:
                if event.attempt >= self.max_attempts:
                    event.status = "DEAD_LETTER"
                    self.dead_letter_queue.append(event)
                else:
                    event.next_retry_at = current_time + self.base_backoff_seconds * (2 ** (event.attempt - 1))
                    remaining.append(event)
        self.queue = remaining
