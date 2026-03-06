import asyncio
import json
import logging
import time
from contextlib import contextmanager
from typing import Dict, Optional

from ...config.database import PaymentDatabase
from ...config.settings import get_payment_settings
from ..config import HighConcurrencyConfig
from ..stores.command_store import CommandStore
from ...Fittbot_Subscriptions.razorpay import process_razorpay_webhook_payload
from redis import Redis
from .payment_event_logger import PaymentEventLogger

logger = logging.getLogger("payments.razorpay.v2.webhook")
pel = PaymentEventLogger("razorpay", "webhook")


class WebhookProcessor:
    def __init__(
        self,
        config: HighConcurrencyConfig,
        payment_db: PaymentDatabase,
        *,
        redis: Optional[Redis] = None,
    ):
        self.config = config
        self.payment_db = payment_db
        self.settings = get_payment_settings()
        self.redis = redis

    async def process(self, command_id: str, store: CommandStore) -> None:
        record = await store.mark_processing(command_id)
        payload = record.payload
        _start = time.perf_counter()
        pel.webhook_received(command_id=command_id, event_type=payload.get("event"))
        try:
            await self._persist(payload)
        except Exception as exc:
            pel.webhook_failed(command_id=command_id, error_code=type(exc).__name__,
                               duration_ms=int((time.perf_counter() - _start) * 1000),
                               event_type=payload.get("event"), error_detail=str(exc))
            logger.exception("Webhook command failed", extra={"command_id": command_id})
            await store.mark_failed(command_id, str(exc))
            return

        pel.webhook_processed(command_id=command_id,
                              duration_ms=int((time.perf_counter() - _start) * 1000),
                              event_type=payload.get("event"))
        await store.mark_completed(
            command_id,
            {"event": payload.get("event"), "webhook_id": payload.get("webhook_id")},
        )

    async def _persist(self, body: Dict) -> None:
        raw = body.get("raw_body")
        signature = body.get("signature")
        if raw is None or signature is None:
            pel.webhook_signature_invalid(command_id="razorpay_webhook")
            raise ValueError("webhook_signature_missing")
        raw_bytes = raw if isinstance(raw, bytes) else raw.encode("utf-8")

        with self._session_scope() as session:
            await process_razorpay_webhook_payload(raw_bytes, signature, session)
        await self._record_capture_marker(body)

    @contextmanager
    def _session_scope(self):
        with self.payment_db.get_session() as session:
            yield session

    async def _record_capture_marker(self, body: Dict) -> None:
        if not self.redis:
            return
        if body.get("event") != "payment.captured":
            return
        pay_entity = body.get("payload", {}).get("payment", {}).get("entity", {})
        payment_id = pay_entity.get("id")
        if not payment_id:
            return
        marker = {
            "subscription_id": pay_entity.get("subscription_id"),
            "amount": pay_entity.get("amount"),
            "currency": pay_entity.get("currency"),
            "method": pay_entity.get("method"),
            "customer_id": pay_entity.get("notes", {}).get("customer_id"),
            "order_id": pay_entity.get("order_id"),
            "captured_at": pay_entity.get("created_at") or int(time.time()),
        }
        key = f"{self.config.redis_prefix}:capture:{payment_id}"
        try:
            await asyncio.to_thread(
                self.redis.set,
                key,
                json.dumps(marker),
                ex=self.config.verify_capture_cache_ttl_seconds,
            )
            masked_payment = (
                f"****{payment_id[-4:]}" if isinstance(payment_id, str) and len(payment_id) > 4 else payment_id
            )
            logger.info(
                "RAZORPAY_CAPTURE_CACHE_SET",
                extra={
                    "payment_id": masked_payment,
                    "subscription_id": marker.get("subscription_id"),
                    "ttl_seconds": self.config.verify_capture_cache_ttl_seconds,
                },
            )
        except Exception:
            logger.exception("Failed to set capture cache marker", extra={"payment_id": payment_id})
