# -*- coding: utf-8 -*-
# pylint: disable=C0111,C0103,R0205

import functools
import json
import logging
import os
import time

import django
from django.conf import settings
from django.db import close_old_connections
import pika
from pika.exchange_type import ExchangeType

LOG_FORMAT = ('%(levelname) -10s %(asctime)s %(name) -30s %(funcName) '
              '-35s %(lineno) -5d: %(message)s')
LOGGER = logging.getLogger(__name__)


class TestAgentConsumer(object):
    """能够处理与 RabbitMQ 之间的异常交互，
    例如通道和连接关闭等情况。

    如果 RabbitMQ 关闭了连接，此类将停止并指示需要重新连接。
    你应该查看输出日志，因为连接被关闭的原因通常是有限的，
    一般与权限问题或套接字超时有关。

    如果通道被关闭，则表示发出的某个命令存在问题，
    这也应该会在输出中体现出来。

    """
    EXCHANGE = 'test_agent_exchange'
    EXCHANGE_TYPE = ExchangeType.direct
    QUEUE = 'test_agent_queue'
    ROUTING_KEY = 'test_agent.routing.key'

    def __init__(self, amqp_url):
        """创建消费者类的新实例，传入用于连接 RabbitMQ 的 AMQP URL。

        :param str amqp_url: 用于连接的 AMQP URL

        """
        self.should_reconnect = False
        self.was_consuming = False

        self._connection = None
        self._channel = None
        self._closing = False
        self._consumer_tag = None
        self._url = amqp_url
        self._consuming = False
        # 在生产环境中，可尝试使用更高的预取值以提高消费者吞吐量
        self._prefetch_count = 1

    def connect(self):
        """此方法连接到 RabbitMQ，返回连接句柄。
        当连接建立后，pika 会调用 on_connection_open 方法。

        :rtype: pika.SelectConnection

        """
        LOGGER.info('Connecting to %s', self._url)
        return pika.SelectConnection(
            parameters=pika.URLParameters(self._url),
            on_open_callback=self.on_connection_open,
            on_open_error_callback=self.on_connection_open_error,
            on_close_callback=self.on_connection_closed)

    def close_connection(self):
        self._consuming = False
        if self._connection.is_closing or self._connection.is_closed:
            LOGGER.info('Connection is closing or already closed')
        else:
            LOGGER.info('Closing connection')
            self._connection.close()

    def on_connection_open(self, _unused_connection):
        """当与 RabbitMQ 的连接建立后，pika 会调用此方法。
        它会传入连接对象的句柄以备使用，但在这里将其标记为未使用。

        :param pika.SelectConnection _unused_connection: 连接对象

        """
        LOGGER.info('Connection opened')
        self.open_channel()

    def on_connection_open_error(self, _unused_connection, err):
        """当无法建立与 RabbitMQ 的连接时，pika 会调用此方法。

        :param pika.SelectConnection _unused_connection: 连接对象
        :param Exception err: 错误信息

        """
        LOGGER.error('Connection open failed: %s', err)
        self.reconnect()

    def on_connection_closed(self, _unused_connection, reason):
        """当与 RabbitMQ 的连接意外关闭时，pika 会调用此方法。
        由于是意外关闭，如果断开连接，将重新连接到 RabbitMQ。

        :param pika.connection.Connection connection: 已关闭的连接对象
        :param Exception reason: 表示连接丢失原因的异常

        """
        self._channel = None
        if self._closing:
            self._connection.ioloop.stop()
        else:
            LOGGER.warning('Connection closed, reconnect necessary: %s', reason)
            self.reconnect()

    def reconnect(self):
        """当连接无法打开或被关闭时会调用此方法。
        指示需要重新连接，然后停止 ioloop。

        """
        self.should_reconnect = True
        self.stop()

    def open_channel(self):
        """通过发出 Channel.Open RPC 命令来打开一个新的 RabbitMQ 通道。
        当 RabbitMQ 响应通道已打开时，pika 将调用 on_channel_open 回调。

        """
        LOGGER.info('Creating a new channel')
        self._connection.channel(on_open_callback=self.on_channel_open)

    def on_channel_open(self, channel):
        """当通道被打开后，pika 会调用此方法。
        通道对象会被传入以供使用。

        由于通道现在已打开，将声明要使用的交换机。

        :param pika.channel.Channel channel: 通道对象

        """
        LOGGER.info('Channel opened')
        self._channel = channel
        self.add_on_channel_close_callback()
        self.setup_exchange(self.EXCHANGE)

    def add_on_channel_close_callback(self):
        """此方法告诉 pika，当 RabbitMQ 意外关闭通道时，
        调用 on_channel_closed 方法。

        """
        LOGGER.info('Adding channel close callback')
        self._channel.add_on_close_callback(self.on_channel_closed)

    def on_channel_closed(self, channel, reason):
        """当 RabbitMQ 意外关闭通道时，pika 会调用此方法。
        通道通常在你尝试执行违反协议的操作时被关闭，例如使用不同的参数
        重新声明交换机或队列。在这种情况下，将关闭连接以终止对象。

        :param pika.channel.Channel: 已关闭的通道
        :param Exception reason: 通道被关闭的原因

        """
        LOGGER.warning('Channel %i was closed: %s', channel, reason)
        self.close_connection()

    def setup_exchange(self, exchange_name):
        """通过调用 Exchange.Declare RPC 命令在 RabbitMQ 上设置交换机。
        当完成时，pika 将调用 on_exchange_declareok 方法。

        :param str|unicode exchange_name: 要声明的交换机名称

        """
        LOGGER.info('Declaring exchange %s', exchange_name)
        cb = functools.partial(self.on_exchange_declareok,
                               userdata=exchange_name)
        self._channel.exchange_declare(exchange=exchange_name,
                                       exchange_type=self.EXCHANGE_TYPE,
                                       durable=True,
                                       callback=cb)

    def on_exchange_declareok(self, _unused_frame, userdata):
        """当 RabbitMQ 完成 Exchange.Declare RPC 命令后，pika 会调用此方法。

        :param pika.Frame.Method unused_frame: Exchange.DeclareOk 响应帧
        :param str|unicode userdata: 额外的用户数据（交换机名称）

        """
        LOGGER.info('Exchange declared: %s', userdata)
        self.setup_queue(self.QUEUE)

    def setup_queue(self, queue_name):
        """通过调用 Queue.Declare RPC 命令在 RabbitMQ 上设置队列。
        当完成时，pika 将调用 on_queue_declareok 方法。

        :param str|unicode queue_name: 要声明的队列名称

        """
        LOGGER.info('Declaring queue %s', queue_name)
        cb = functools.partial(self.on_queue_declareok, userdata=queue_name)
        self._channel.queue_declare(queue=queue_name, durable=True, callback=cb)

    def on_queue_declareok(self, _unused_frame, userdata):
        """当 setup_queue 中发出的 Queue.Declare RPC 调用完成后，
        pika 会调用此方法。在此方法中，将通过发出 Queue.Bind RPC 命令，
        使用路由键将队列和交换机绑定在一起。当此命令完成时，
        pika 将调用 on_bindok 方法。

        :param pika.frame.Method _unused_frame: Queue.DeclareOk 帧
        :param str|unicode userdata: 额外的用户数据（队列名称）

        """
        queue_name = userdata
        LOGGER.info('Binding %s to %s with %s', self.EXCHANGE, queue_name,
                    self.ROUTING_KEY)
        cb = functools.partial(self.on_bindok, userdata=queue_name)
        self._channel.queue_bind(queue_name,
                                 self.EXCHANGE,
                                 routing_key=self.ROUTING_KEY,
                                 callback=cb)

    def on_bindok(self, _unused_frame, userdata):
        """当 Queue.Bind 方法完成后，pika 会调用此方法。
        此时将设置通道的预取数量。

        :param pika.frame.Method _unused_frame: Queue.BindOk 响应帧
        :param str|unicode userdata: 额外的用户数据（队列名称）

        """
        LOGGER.info('Queue bound: %s', userdata)
        self.set_qos()

    def set_qos(self):
        """此方法设置消费者预取，使每次只投递一条消息。
        消费者必须确认该消息后，RabbitMQ 才会投递下一条。
        你应该尝试不同的预取值以达到期望的性能。

        """
        self._channel.basic_qos(prefetch_count=self._prefetch_count,
                                callback=self.on_basic_qos_ok)

    def on_basic_qos_ok(self, _unused_frame):
        """当 Basic.QoS 方法完成后，pika 会调用此方法。
        此时将通过调用 start_consuming 开始消费消息，
        该方法会发出所需的 RPC 命令来启动消费流程。

        :param pika.frame.Method _unused_frame: Basic.QosOk 响应帧

        """
        LOGGER.info('QOS set to: %d', self._prefetch_count)
        self.start_consuming()

    def start_consuming(self):
        """此方法通过先调用 add_on_cancel_callback 来设置消费者，
        以便在 RabbitMQ 取消消费者时收到通知。然后发出 Basic.Consume
        RPC 命令，该命令返回用于在 RabbitMQ 中唯一标识消费者的消费者标签。
        保存该值以便在想要取消消费时使用。on_message 方法作为回调传入，
        当消息完全接收时 pika 会调用它。

        """
        LOGGER.info('Issuing consumer related RPC commands')
        self.add_on_cancel_callback()
        self._consumer_tag = self._channel.basic_consume(
            self.QUEUE, self.on_message)
        self.was_consuming = True
        self._consuming = True

    def add_on_cancel_callback(self):
        """添加一个回调，当 RabbitMQ 因某种原因取消消费者时将被调用。
        如果 RabbitMQ 确实取消了消费者，pika 将调用 on_consumer_cancelled。

        """
        LOGGER.info('Adding consumer cancellation callback')
        self._channel.add_on_cancel_callback(self.on_consumer_cancelled)

    def on_consumer_cancelled(self, method_frame):
        """当 RabbitMQ 为正在接收消息的消费者发送 Basic.Cancel 时，
        pika 会调用此方法。

        :param pika.frame.Method method_frame: Basic.Cancel 帧

        """
        LOGGER.info('Consumer was cancelled remotely, shutting down: %r',
                    method_frame)
        self._channel.close()

    def on_message(self, _unused_channel, basic_deliver, properties, body):
        """当 RabbitMQ 投递消息时，pika 会调用此方法。
        解析消息体 JSON，根据 type 分发到对应处理器，处理完成后 ack，异常时 nack。

        :param pika.channel.Channel _unused_channel: 通道对象
        :param pika.Spec.Basic.Deliver: basic_deliver 方法
        :param pika.Spec.BasicProperties: 属性
        :param bytes body: 消息体

        """
        delivery_tag = basic_deliver.delivery_tag
        LOGGER.info('Received message # %s from %s', delivery_tag, properties.app_id)

        # 关闭已过期的 Django DB 连接，避免 PostgreSQL 断开空闲连接后
        # 下次 ORM 操作报 "connection already closed"
        close_old_connections()

        try:
            data = json.loads(body)
        except (json.JSONDecodeError, TypeError) as e:
            LOGGER.warning('Failed to parse message body as JSON: %s, body=%s', e, body[:200])
            self.acknowledge_message(delivery_tag)
            return

        msg_type = data.get('type')
        if not msg_type:
            LOGGER.warning('Message missing "type" field, skipping: %s', data.get('uuid', 'unknown'))
            self.acknowledge_message(delivery_tag)
            return

        try:
            if msg_type == 'start':
                self._handle_start_message(data)
            elif msg_type == 'step':
                self._handle_step_message(data)
            elif msg_type == 'end':
                self._handle_end_message(data)
            else:
                LOGGER.warning('Unknown message type: %s', msg_type)
        except Exception:
            LOGGER.exception('Error processing message type=%s, delivery_tag=%s, skipping',
                             msg_type, delivery_tag)

        self.acknowledge_message(delivery_tag)

    # ── 会话查找 ──────────────────────────────────────────────

    @staticmethod
    def _validate_session(session_id):
        """验证 session_id 对应的 ChatSession 存在，返回 ChatSession 或 None。"""
        from agent.models import ChatSession

        if not session_id:
            LOGGER.error('Message missing qa_agent_session_id')
            return None

        try:
            return ChatSession.objects.select_related('group').get(session_id=session_id)
        except ChatSession.DoesNotExist:
            LOGGER.error('ChatSession not found for session_id=%s', session_id)
            return None

    @staticmethod
    def _ws_push(session_id, event, payload):
        """通过 channel_layer 推送 WebSocket 消息到订阅了该 session 的前端。
        推送到 session 级 group: multi_agent_testagent_{session_id}
        """
        if not session_id:
            return
        try:
            from asgiref.sync import async_to_sync
            from channels.layers import get_channel_layer

            group_name = f"multi_agent_testagent_{session_id}"
            message = {'event': event, **payload}
            channel_layer = get_channel_layer()
            async_to_sync(channel_layer.group_send)(
                group_name,
                {
                    "type": "send_data",
                    "message": message,
                }
            )
        except Exception as exc:
            LOGGER.warning('[WS] Push failed: event=%s, session_id=%s, error=%s', event, session_id, exc)

    # ── Start 消息处理 ───────────────────────────────────────

    def _handle_start_message(self, data):
        """处理 start 消息：创建 TestAgentExecution 记录，保存初始 xmind 用例树。
        同一个 qa_agent_session_id 可能并行多个任务，每次 start 都新建记录。
        """
        from agent.models import TestAgentExecution

        session_id = data.get('qa_agent_session_id', '')
        chat_session = self._validate_session(session_id)
        if chat_session is None:
            return

        TestAgentExecution.objects.create(
            session_id=session_id,
            group=chat_session.group,
            testagent_session_id=data.get('session_id') or '',
            timestamp=data.get('timestamp') or 0.0,
            case_name=data.get('case_name') or '',
            dev_info=data.get('dev_info') or {},
            xmind=data.get('xmind') or [],
            md5=data.get('md5') or '',
            report_id=data.get('report_id') or '',
            pod_id=data.get('pod_id') or '',
            parent_task_id=data.get('parent_task_id') or '',
            platform=data.get('platform') or '',
            device_id=data.get('device_id') or '',
            status='running',
        )
        LOGGER.info('Handled start message for session_id=%s', session_id)

        # WebSocket 推送 start 事件到订阅该 session 的前端
        self._ws_push(session_id, 'TestAgentStart', {
            'session_id': session_id,
            'testagent_session_id': data.get('session_id') or '',
            'timestamp': data.get('timestamp') or 0.0,
            'case_name': data.get('case_name') or '',
            'dev_info': data.get('dev_info') or {},
            'platform': data.get('platform') or '',
            'device_id': data.get('device_id') or '',
            'xmind': data.get('xmind') or [],
            'status': 'running',
        })

    # ── Step 消息处理 ────────────────────────────────────────

    def _handle_step_message(self, data):
        """处理 step 消息：在事务中锁定 TestAgentExecution，递归更新 xmind 节点状态。
        通过 qa_agent_session_id + session_id 联合定位具体记录。
        """
        from django.db import transaction
        from agent.models import TestAgentExecution

        session_id = data.get('qa_agent_session_id', '')
        testagent_session_id = data.get('session_id') or ''
        xmind_node_id = data.get('xmind_node_id', '')
        success = data.get('success', False)
        description = data.get('description', '')
        assertion = data.get('assertion', '')

        try:
            with transaction.atomic():
                execution = (
                    TestAgentExecution.objects
                    .select_for_update()
                    .get(session_id=session_id, testagent_session_id=testagent_session_id)
                )

                xmind_data = execution.xmind
                if not xmind_data:
                    LOGGER.warning('xmind tree not initialized for session_id=%s', session_id)
                    return

                node = self._find_xmind_node(xmind_data, xmind_node_id)
                if node is None:
                    LOGGER.warning('xmind_node_id=%s not found in tree for session_id=%s',
                                   xmind_node_id, session_id)
                    return

                node['success'] = success
                node['description'] = description
                node['assertion'] = assertion

                execution.xmind = xmind_data
                execution.save(update_fields=['xmind'])

        except TestAgentExecution.DoesNotExist:
            LOGGER.warning('TestAgentExecution not found for session_id=%s, testagent_session_id=%s (step before start?)',
                           session_id, testagent_session_id)
            return

        LOGGER.info('Handled step message for session_id=%s, testagent_session_id=%s, node=%s, success=%s',
                     session_id, testagent_session_id, xmind_node_id, success)

        # WebSocket 推送 step 事件
        self._ws_push(session_id, 'TestAgentStep', {
            'session_id': session_id,
            'testagent_session_id': testagent_session_id,
            'xmind_node_id': xmind_node_id,
            'success': success,
            'description': description,
            'assertion': assertion,
        })

    @staticmethod
    def _find_xmind_node(tree, node_id):
        """递归查找 xmind 树中 id == node_id 的节点，返回节点 dict 或 None。
        支持 list（顶层）和 dict（嵌套 data/children）两种结构。
        """
        if isinstance(tree, list):
            for item in tree:
                result = TestAgentConsumer._find_xmind_node(item, node_id)
                if result is not None:
                    return result
        elif isinstance(tree, dict):
            # 检查当前节点
            if tree.get('id') == node_id:
                return tree
            # 深入 data 字段（xmind 根节点的 content[].data.data 结构）
            data = tree.get('data')
            if isinstance(data, dict):
                result = TestAgentConsumer._find_xmind_node(data, node_id)
                if result is not None:
                    return result
            # 深入 children 字段
            children = tree.get('children')
            if isinstance(children, list):
                for child in children:
                    result = TestAgentConsumer._find_xmind_node(child, node_id)
                    if result is not None:
                        return result
            # 深入 content 字段（sheet 级别）
            content = tree.get('content')
            if isinstance(content, list):
                for item in content:
                    result = TestAgentConsumer._find_xmind_node(item, node_id)
                    if result is not None:
                        return result
        return None

    # ── End 消息处理 ─────────────────────────────────────────

    def _handle_end_message(self, data):
        """处理 end 消息：更新 TestAgentExecution 和 ChatSession 的状态。
        通过 qa_agent_session_id + session_id 联合定位具体记录。
        """
        from django.utils import timezone
        from agent.models import ChatSession, TestAgentExecution

        session_id = data.get('qa_agent_session_id', '')
        testagent_session_id = data.get('session_id') or ''
        success = data.get('success', False)
        statistics = data.get('statistics', {})
        new_status = 'completed' if success else 'failed'

        try:
            execution = TestAgentExecution.objects.get(
                session_id=session_id, testagent_session_id=testagent_session_id)
        except TestAgentExecution.DoesNotExist:
            LOGGER.error('TestAgentExecution not found for session_id=%s, testagent_session_id=%s (end message)',
                         session_id, testagent_session_id)
            return

        execution.status = new_status
        execution.statistics = statistics
        execution.ended_at = timezone.now()
        execution.save(update_fields=['status', 'statistics', 'ended_at'])

        # 同步更新关联 ChatSession 的状态（session_id 与 ChatSession.session_id 一致）
        updated = ChatSession.objects.filter(session_id=session_id).update(status=new_status)
        if not updated:
            LOGGER.warning('ChatSession not found for session_id=%s when handling end message', session_id)

        LOGGER.info('Handled end message for session_id=%s, status=%s', session_id, new_status)

        # WebSocket 推送 end 事件
        self._ws_push(session_id, 'TestAgentEnd', {
            'session_id': session_id,
            'testagent_session_id': testagent_session_id,
            'success': success,
            'status': new_status,
            'statistics': statistics,
        })

    def acknowledge_message(self, delivery_tag):
        """通过发送 Basic.Ack RPC 方法来确认从 RabbitMQ 收到的消息投递。

        :param int delivery_tag: 来自 Basic.Deliver 帧的投递标签

        """
        LOGGER.info('Acknowledging message %s', delivery_tag)
        self._channel.basic_ack(delivery_tag)

    def stop_consuming(self):
        """通过发送 Basic.Cancel RPC 命令告诉 RabbitMQ 你想停止消费。

        """
        if self._channel:
            LOGGER.info('Sending a Basic.Cancel RPC command to RabbitMQ')
            cb = functools.partial(self.on_cancelok,
                                   userdata=self._consumer_tag)
            self._channel.basic_cancel(self._consumer_tag, cb)

    def on_cancelok(self, _unused_frame, userdata):
        """当 RabbitMQ 确认取消消费者时，pika 会调用此方法。
        此时将关闭通道。这将触发 on_channel_closed 方法，
        进而关闭连接。

        :param pika.frame.Method _unused_frame: Basic.CancelOk 帧
        :param str|unicode userdata: 额外的用户数据（消费者标签）

        """
        self._consuming = False
        LOGGER.info(
            'RabbitMQ acknowledged the cancellation of the consumer: %s',
            userdata)
        self.close_channel()

    def close_channel(self):
        """通过发出 Channel.Close RPC 命令来干净地关闭与 RabbitMQ 的通道。

        """
        LOGGER.info('Closing the channel')
        self._channel.close()

    def run(self):
        """通过连接到 RabbitMQ 然后启动 IOLoop 来运行消费者，
        IOLoop 会阻塞并允许 SelectConnection 运行。

        """
        self._connection = self.connect()
        self._connection.ioloop.start()

    def stop(self):
        """通过停止 RabbitMQ 消费者来干净地关闭连接。当 RabbitMQ 确认取消后，
        pika 将调用 on_cancelok，然后关闭通道和连接。IOLoop 被重新启动是因为
        此方法在按下 CTRL-C 引发 KeyboardInterrupt 异常时被调用。该异常会停止
        IOLoop，而 pika 需要 IOLoop 运行才能与 RabbitMQ 通信。在启动 IOLoop
        之前发出的所有命令都会被缓冲但不会被处理。

        """
        if not self._closing:
            self._closing = True
            LOGGER.info('Stopping')
            if self._consuming:
                self.stop_consuming()
                self._connection.ioloop.start()
            else:
                self._connection.ioloop.stop()
            LOGGER.info('Stopped')


def main():
    # 确保 Django 环境已初始化（作为独立进程运行时需要）
    os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'aiplatform.settings')
    django.setup()

    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
    amqp_url = getattr(settings, 'RABBITMQ_URL', '')
    consumer = TestAgentConsumer(amqp_url)
    consumer.run()


if __name__ == '__main__':
    main()
