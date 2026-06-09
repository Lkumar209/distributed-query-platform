import asyncio
import signal

import structlog
from confluent_kafka import Consumer, KafkaError, KafkaException

from ingestion.arrow_serializer import deserialize_batch
from ingestion.config import settings

log = structlog.get_logger(__name__)


class EventConsumer:
    def __init__(self, output_queue: asyncio.Queue) -> None:
        self._queue = output_queue
        self._running = False
        self._consumer: Consumer | None = None

    def _make_consumer(self) -> Consumer:
        return Consumer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.kafka_group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "max.poll.interval.ms": 300000,
            "session.timeout.ms": 30000,
        })

    def _on_assign(self, consumer: Consumer, partitions: list) -> None:
        log.info("kafka_partition_assigned", partitions=[str(p) for p in partitions])

    def _on_revoke(self, consumer: Consumer, partitions: list) -> None:
        log.info("kafka_partition_revoked", partitions=[str(p) for p in partitions])
        try:
            consumer.commit(asynchronous=False)
        except KafkaException as exc:
            log.warning("kafka_commit_on_revoke_failed", error=str(exc))

    async def run(self) -> None:
        self._running = True
        loop = asyncio.get_event_loop()
        loop.add_signal_handler(signal.SIGTERM, self.stop)

        self._consumer = self._make_consumer()
        self._consumer.subscribe(
            [settings.kafka_topic],
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
        )
        log.info("kafka_consumer_started", topic=settings.kafka_topic)

        batch: list[bytes] = []
        try:
            while self._running:
                msg = await loop.run_in_executor(
                    None,
                    lambda: self._consumer.poll(settings.kafka_poll_timeout_ms),
                )
                if msg is None:
                    if batch:
                        await self._flush_batch(batch)
                        batch = []
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    log.error("kafka_message_error", error=str(msg.error()))
                    continue

                batch.append(msg.value())

                if len(batch) >= settings.kafka_batch_size:
                    await self._flush_batch(batch)
                    await loop.run_in_executor(
                        None, lambda: self._consumer.commit(asynchronous=False)
                    )
                    batch = []

        finally:
            if batch:
                await self._flush_batch(batch)
            try:
                self._consumer.commit(asynchronous=False)
            except KafkaException as exc:
                log.warning("kafka_final_commit_failed", error=str(exc))
            self._consumer.close()
            log.info("kafka_consumer_stopped")

    async def _flush_batch(self, raw_messages: list[bytes]) -> None:
        records: list[dict] = []
        for raw in raw_messages:
            try:
                records.extend(deserialize_batch(raw))
            except Exception as exc:
                log.warning("arrow_deserialize_error", error=str(exc))
        if records:
            await self._queue.put(records)
            log.info("kafka_batch_flushed", records=len(records))

    def stop(self) -> None:
        log.info("kafka_consumer_shutdown_requested")
        self._running = False
