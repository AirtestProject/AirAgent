# -*- coding: utf-8 -*-
import logging
import time

from django.core.management.base import BaseCommand
from django.conf import settings

from api.rabbitmq.consumer import TestAgentConsumer

LOG_FORMAT = ('%(levelname) -10s %(asctime)s %(name) -30s %(funcName) '
              '-35s %(lineno) -5d: %(message)s')
logger = logging.getLogger(__name__)


class Command(BaseCommand):
    help = '启动 RabbitMQ 消费者进程，消费 test_agent_queue 队列中的消息'

    def add_arguments(self, parser):
        parser.add_argument(
            '--amqp-url',
            type=str,
            default=getattr(settings, 'TEST_AGENT_EXECUTION_RABBITMQ_URL'),
            help='AMQP 连接 URL（默认从 settings.RABBITMQ_URL 获取）',
        )
        parser.add_argument(
            '--reconnect-delay',
            type=int,
            default=5,
            help='重连延迟时间（秒），默认 5 秒',
        )

    def handle(self, *args, **options):
        logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
        amqp_url = options['amqp_url']
        reconnect_delay = options['reconnect_delay']

        self.stdout.write(self.style.SUCCESS(f'启动 RabbitMQ 消费者，连接到: {amqp_url}'))

        while True:
            try:
                consumer = TestAgentConsumer(amqp_url)
                consumer.run()
            except KeyboardInterrupt:
                consumer.stop()
                self.stdout.write(self.style.WARNING('消费者已手动停止'))
                break
            except Exception as e:
                logger.error('消费者异常退出: %s', e)

            if consumer.should_reconnect:
                consumer.stop()
                self.stdout.write(self.style.WARNING(
                    f'消费者将在 {reconnect_delay} 秒后重新连接...'
                ))
                time.sleep(reconnect_delay)
            else:
                break

        self.stdout.write(self.style.SUCCESS('RabbitMQ 消费者进程已退出'))
