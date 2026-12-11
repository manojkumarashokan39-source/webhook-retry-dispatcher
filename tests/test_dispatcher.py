from dispatcher.rate_limiter import SlidingWindowRateLimiter
from dispatcher.worker import DeliveryResponse, WebhookDispatcher, WebhookEvent


def test_exponential_backoff():
    responses = [DeliveryResponse(503), DeliveryResponse(200)]
    disp = WebhookDispatcher("secret", lambda u, p, h: responses.pop(0), SlidingWindowRateLimiter(10, 60))
    evt = WebhookEvent("e1", "https://example.com/hook", {"ok": True})
    disp.enqueue(evt)
    disp.process_due_events(0.0)
    assert evt.next_retry_at == 2.0
    disp.process_due_events(2.0)
    assert evt.status == "DELIVERED"
