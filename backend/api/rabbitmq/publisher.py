#!/usr/bin/env
# -*- coding: utf-8 -*-
"""doc for Producer class."""
from datetime import datetime, timezone
import json
import os
import pika
import logging

LOG_FORMAT = ('%(levelname) -10s %(asctime)s %(name) -30s %(funcName) '
              '-35s %(lineno) -5d: %(message)s')
LOGGER = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)

# RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "")
# CHAT_INSIGHT_QUEUE = os.environ.get("CHAT_INSIGHT_QUEUE", "chat-insight-intake")
# CHAT_INSIGHT_MESSAGE_TTL = int(os.environ.get("CHAT_INSIGHT_MESSAGE_TTL", 86400000))


class Producer(object):
    """Publisher that uses the default exchange to publish messages directly
    to a queue by routing_key (queue name). Supports delivery confirmations
    and persistent messages.
    """

    def __init__(self, amqp_url, routing_key):
        """Setup the publisher object.
        :param str amqp_url: The URL for connecting to RabbitMQ
        :param str routing_key: The target queue name (used as routing_key
            with the default exchange)f
        """
        super(Producer, self).__init__()
        self._connection = None
        self._channel = None
        self._url = amqp_url
        self.routing_key = routing_key

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.stop()

    def connect(self):
        """Connect to RabbitMQ and open a channel with delivery confirmations.
        :rtype: pika.BlockingConnection
        """
        LOGGER.info('Connecting to {amqp_url}'.format(amqp_url=self._url))
        self._connection = pika.BlockingConnection(
            pika.URLParameters(self._url))
        self.open_channel()

    def open_channel(self):
        """Open a new channel and enable delivery confirmations."""
        LOGGER.info('Creating a new channel')
        self._channel = self._connection.channel()
        self.confirm_delivery()

    def confirm_delivery(self):
        LOGGER.info('turn on delivery confirmations')
        self._channel.confirm_delivery()

    def publish_message(self, message):
        """Publish a message directly to the queue (default exchange)."""
        body = json.dumps(message, ensure_ascii=False)
        self._channel.basic_publish(
            exchange='', routing_key=self.routing_key,
            body=body, properties=pika.BasicProperties(
                delivery_mode=2,  # 持久化
                content_type="application/json",
            ),)
        LOGGER.info('Published to queue: {}'.format(self.routing_key))

    def stop(self):
        """Stop the example by closing the channel and connection. We
        set a flag here so that we stop scheduling new messages to be
        published. The IOLoop is started because this method is
        invoked by the Try/Catch below when KeyboardInterrupt is caught.
        Starting the IOLoop again will allow the publisher to cleanly
        disconnect from RabbitMQ.
        """
        LOGGER.info('Stopping')
        self.close_channel()
        self.close_connection()
        LOGGER.info('Stopped')

    def close_channel(self):
        """Invoke this command to close the channel with RabbitMQ by sending
        the Channel.Close RPC command.
        """
        if self._channel is not None:
            LOGGER.info('Closing the channel')
            self._channel.close()

    def close_connection(self):
        """This method closes the connection to RabbitMQ."""
        if self._connection is not None:
            LOGGER.info('Closing connection')
            self._connection.close()



def build_test_message(kb_id: str, content: str | None = None, index: int = 0) -> dict:
    """构造一条符合 ChatInsightMessage 结构的测试消息。

    Args:
        kb_id: 知识库 ID
        content: 自定义 Markdown 内容，为 None 时使用默认示例
        index: 消息序号，用于区分多条测试消息
    """
    now = datetime.now(timezone.utc)
    timestamp_str = now.strftime("%Y-%m-%dT%H%M%S")
    short_id = uuid.uuid4().hex[:8]

    if content is None:
        content = (
            f"# 测试知识条目 #{index + 1}\n\n"
            f"这是一条测试消息，发送时间: {now.isoformat()}\n\n"
            "## 背景\n\n"
            "在自动化测试流水线中，需要验证 chat_insight_consumer 能够正确消费并处理消息。\n\n"
            "## 结论\n\n"
            "- 消息格式必须包含 kb_id / content / source_ref / filename 四个必填字段\n"
            "- msg_id 可选，不传时 consumer 端自动生成 UUID\n"
            f"- 本条消息序号: {index + 1}\n"
        )

    return {
        "kb_id": kb_id,
        "content": content,
        "source_ref": f"test-script://manual/{timestamp_str}",
        "filename": f"{timestamp_str}-{short_id}.md",
        "msg_id": str(uuid.uuid4()),
    }


if __name__ == '__main__':
    import uuid
    amqp_url = ''
    routing_key = 'chat-insight-intake'
    with Producer(amqp_url, routing_key) as producer:
        message = build_test_message("test-kb-id", index=0)
        producer.publish_message(message)
