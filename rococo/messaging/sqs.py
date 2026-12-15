"""A connection to AWS SQS that allows sending and receiving messages to and from queues."""
import json
import logging
import uuid
import boto3
from dotenv import dotenv_values

from . import MessageAdapter

logger = logging.getLogger(__name__)


class SqsConnection(MessageAdapter):
    """A connection to AWS SQS that allows sending and receiving messages to and from queues."""

    def __init__(self, aws_access_key_id: str = None,
                 aws_access_key_secret: str = None,
                 region_name: str = None,
                 consume_config_file_path: str = None,
                 endpoint_url: str = None):
        """Initializes a new SQS connection.

        Args:
            aws_access_key_id (str): The AWS access key ID.
            aws_access_key_secret (str): The AWS access key secret.
            region_name (str): The AWS region name.
            consume_config_file_path (str): Optional dotenv file with consumer
                settings (LISTEN_INTERVAL, VISIBILITY_TIMEOUT, EXIT_WHEN_FINISHED).
            endpoint_url (str): Optional SQS endpoint URL, for local doubles
                such as moto or LocalStack (defaults to real AWS when None).
        """

        self._aws_access_key_id = aws_access_key_id
        self._aws_access_key_secret = aws_access_key_secret
        self._region_name = region_name
        self._consume_config_file_path = consume_config_file_path
        self._endpoint_url = endpoint_url or None
        self._sqs = boto3.resource('sqs',
                                   aws_access_key_id=self._aws_access_key_id,
                                   aws_secret_access_key=self._aws_access_key_secret,
                                   region_name=self._region_name,
                                   endpoint_url=self._endpoint_url)
        self._queue_map = {}

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        pass

    def _read_consume_config(self):
        if self._consume_config_file_path is None:
            return {}
        return dotenv_values(self._consume_config_file_path)

    def _resolve_queue_url(self, queue_name: str, create_missing: bool = False) -> str:
        """Resolve a queue name to its real QueueUrl.

        Resolution goes through `get_queue_url`: a missing queue raises
        `QueueDoesNotExist` instead of silently creating a new queue. Pass
        `create_missing=True` to opt in to creating the queue.

        Args:
            queue_name (str): The name of the queue to resolve.
            create_missing (bool): Create the queue if it does not exist.

        Returns:
            str: The resolved QueueUrl.
        """
        if queue_name in self._queue_map:
            return self._queue_map[queue_name]

        client = self._sqs.meta.client
        try:
            response = client.get_queue_url(QueueName=queue_name)
            queue_url = response['QueueUrl']
        except client.exceptions.QueueDoesNotExist:
            if not create_missing:
                raise
            logger.warning("Queue %s does not exist; creating it (create_missing=True).",
                           queue_name)
            queue_url = self._sqs.create_queue(QueueName=queue_name).url

        self._queue_map[queue_name] = queue_url
        return queue_url

    def send_message(self, queue_name: str, message: dict, create_missing: bool = False):
        """Sends a message to the specified SQS queue.

        Args:
            queue_name (str): The name of the queue to send the message to.
            message (dict): The message to send.
            create_missing (bool): Create the queue if it does not exist.
                Defaults to False — a missing queue raises QueueDoesNotExist
                instead of silently creating one.
        """
        queue_url = self._resolve_queue_url(queue_name, create_missing=create_missing)
        queue = self._sqs.Queue(queue_url)

        message_attributes = {}
        correlation_id = message.get('correlation_id') if isinstance(message, dict) else None
        if correlation_id is not None:
            message_attributes['correlation_id'] = {
                'DataType': 'String',
                'StringValue': str(correlation_id),
            }

        queue.send_message(QueueUrl=queue_url,
                           MessageBody=json.dumps(message),
                           MessageAttributes=message_attributes)

    def consume_messages(self, queue_name: str, callback_function: callable = None,
                         create_missing: bool = False):
        """Consumes messages from the specified SQS queue.

        Messages are deleted only after the callback returns successfully;
        a failed callback leaves the message in flight so SQS redelivers it
        after the visibility timeout instead of silently discarding it.

        Args:
            queue_name (str): The name of the queue to consume messages from.
            callback_function (callable): The function to call when a message is received.
            create_missing (bool): Create the queue if it does not exist.
        """

        def _delete_queue_message(queue, handle):
            logger.info("Deleting message.")
            queue.delete_messages(
                Entries=[
                    {
                        'Id': str(uuid.uuid4()),
                        'ReceiptHandle': handle
                    },
                ]
            )

        logger.info("Connecting to SQS queue: %s...", queue_name)
        queue = self._sqs.Queue(self._resolve_queue_url(queue_name, create_missing=create_missing))

        consume_config = self._read_consume_config()

        logger.info(f"Use consume config: {consume_config}")

        while True:
            logger.info("Fetching messages from SQS queue: %s...", queue_name)
            if 'VISIBILITY_TIMEOUT' in consume_config:
                responses = queue.receive_messages(
                    AttributeNames=['All'],
                    MaxNumberOfMessages=1,
                    WaitTimeSeconds=int(
                        consume_config.get('LISTEN_INTERVAL', 20)),
                    VisibilityTimeout=int(
                        consume_config.get('VISIBILITY_TIMEOUT', 30))
                )
            else:
                responses = queue.receive_messages(
                    AttributeNames=['All'],
                    MaxNumberOfMessages=1,
                    WaitTimeSeconds=int(
                        consume_config.get('LISTEN_INTERVAL', 20))
                )

            if not responses:
                logger.info("No messages left in queue.")
                if consume_config.get('EXIT_WHEN_FINISHED') == '1':
                    logger.info(
                        "EXIT_WHEN_FINISHED=1 and no messages left in queue. Exiting...")
                    return
                continue

            response = responses[0]
            try:
                body = json.loads(response.body)
                if callback_function is not None:
                    callback_function(body)
            except Exception as _:  # pylint: disable=W0718
                logger.exception("Error processing message...")
                # Conditional delete: keep the message for redelivery on failure.
                continue
            _delete_queue_message(queue, response.receipt_handle)
