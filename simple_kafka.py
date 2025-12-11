from collections import defaultdict
from dataclasses import dataclass, field
from email import message
import enum
import time
import threading
import random

# Concurrency -> a single chef balances cooking, chopping, stirring. One worker doing many tasks and rapidly context switching.
# Helps with i/o bound tasks. Python does this with a GIL.

# Paralellism -> multiple chefs doing tasks.
# Helps with CPU bound tasks. Python requires multiple processes, each get their own memory and GIL
# Thousands of threads overwhelm the system.

# Asyncio is a framework that runs single-threaded so no race conditions to worry about.
# Instead a thread<->OS thread, Coroutine = lightweight python object, spins up thousands.
# async def & await allows for I/O heavy tasks (web servers, crawlers, DB queries etc.)
# Under the hood, it runs a central event loop (like JS). App Code "yields control" explcitly with await keyword.
# While coroutine waits for I/O, event loop schedules other coroutines to run.
# You can have thousands of coroutines within a single thread.
# The overhead is lightweight -> instruction ptr, local vars, stack frame.

# Kafka
# Cluster -has many→ Topic -has many→ Partition -has many→ Message


@dataclass
class Message:
    key: str | None  # when key is not set, use round robin distribution to paritions.
    value: str
    timestamp: float = field(default_factory=time.time)
    offset: int = -1  # set when appended to parition


class Partition:
    """
    A partition is an ordered, immutatable sequence of messages.
    Append only log.
    Key determines which partition is selected. Or round-robin distribution is chosen when key is null.
    """

    def __init__(self, partition_id: int):
        self.partition_id = partition_id
        self.messages: list[Message] = []
        self.lock = threading.Lock()

    def append(self, message: Message) -> int:
        """
        Append message and return its offset.
        Offset marks where a message is within the log.
        We lock the thread, to prevent concurrent messaage array updates.
        """
        # mutex -> mutually exclusive lock for critical section. Only allows one thread to enter at a time.
        with self.lock:
            offset = len(self.messages)
            message.offset = offset
            self.messages.append(message)
            return offset

    def read(self, offset: int, max_messages: int = 10) -> list[Message]:
        """Read messages starting from offset"""
        # mutex -> mutually exclusive lock for critical section. Only allows one thread to enter at a time.
        with self.lock:
            # If offset is -1 (no committed offset), start from 0
            if offset < 0:
                offset = 0
            if offset >= len(self.messages):
                return []
            return self.messages[offset : offset + max_messages]

    def get_high_watermark(self) -> int:
        """get the next offset to be written (end of log)"""
        with self.lock:
            return len(self.messages)


class Topic:
    """
    A topic is divided into partitions for paralellism and ordering.
    Key insight: ordering is only guranteed within a parition.
    """

    def __init__(self, name: str, num_partitions: int = 3):
        self.name = name
        self.partitions = [Partition(i) for i in range(num_partitions)]

    def get_partition(self, partition_id: int) -> Partition:
        return self.partitions[partition_id]

    def num_partitions(self) -> int:
        return len(self.partitions)


class PartitionAssignmentStrategy(enum.Enum):
    ROUND_ROBIN = "round_robin"
    RANGE = "range"


@dataclass
class ConsumerGroupState:
    """State for a consumer group"""

    group_id: str
    members: set[str] = field(default_factory=set)
    # Map of (topic, parition) -> consumer_id
    assignments: dict[tuple[str, int], str] = field(default_factory=dict)
    # Map of (topic, parition) -> offset
    # If a consumer crashes and/or partitions rebalance, new consumers pick up streaming from group offset.
    offsets: dict[tuple[str, int], int] = field(
        default_factory=lambda: defaultdict(int)
    )


class Broker:
    """
    The broker manages topics, handles producer writes and coordinates consumers.
    In real kafka, you'd have mmultiple brokers with leadership election.
    """

    def __init__(self):
        self.topics: dict[str, Topic] = {}
        self.consumer_groups: dict[str, ConsumerGroupState] = {}
        self.lock = threading.Lock()

    def create_topic(self, name: str, num_partitions: int = 3) -> Topic:
        """Create a new topic"""
        with self.lock:
            # Check if topic already exists.
            if name in self.topics:
                return self.topics[name]
            topic = Topic(name, num_partitions)
            self.topics[name] = topic
            return topic

    def get_topic(self, name: str) -> Topic | None:
        return self.topics.get(name)

    def register_consumer(self, group_id: str, consumer_id: str, topics: list[str]):
        """Register a consumer in a group and trigger rebalance"""
        with self.lock:
            if group_id not in self.consumer_groups:
                self.consumer_groups[group_id] = ConsumerGroupState(group_id)

            group = self.consumer_groups[group_id]
            group.members.add(consumer_id)

            self._rebalance_group(group, topics)

    def _rebalance_group(self, group: ConsumerGroupState, topics: list[str]):
        """
        Rebalance partitions among consumers.
        Key insight: This is how kafka achieves load balancing.
        This method is called within a lock/mutex.
        """
        # 1. Clear old assignments.

        # 2. Collect all partitions across topics
        all_partitions = []
        for topic_name in topics:
            topic = self.topics.get(topic_name)
            if topic:
                for i in range(topic.num_partitions()):
                    all_partitions.append((topic_name, i))

        # 3. Round-robin assignment
        members_list = sorted(list(group.members))
        for idx, (topic_name, partition_id) in enumerate(all_partitions):
            consumer_id = members_list[idx % len(members_list)]
            group.assignments[(topic_name, partition_id)] = consumer_id

    def get_assignments(self, group_id: str, consumer_id: str) -> list[tuple[str, int]]:
        """Get partition assignments for a consumer"""
        with self.lock:
            group = self.consumer_groups.get(group_id)
            if not group:
                return []

        return [
            (topic, partition)
            for (topic, partition), cid in group.assignments.items()
            if cid == consumer_id
        ]

    def commit_offset(
        self, group_id: str, consumer_id: str, topic: str, partition: int, offset: int
    ):
        """
        Commit offset for a consumer group.
        Key insight: Offset is stored per (group, topic, partition), NOT per consumer!
        This enables crash recovery, if a consumer crashes and/or partitions rebalance,
        new consumers pick up group groups last committed offset.
        """
        with self.lock:
            group = self.consumer_groups.get(group_id)
            if group:
                group.offsets[(topic, partition)] = offset

    def get_offset(self, group_id: str, topic: str, partition: int) -> int:
        """
        Get committed offset for a consumer group.
        """
        with self.lock:
            group = self.consumer_groups.get(group_id)
            if group:
                return group.offsets.get((topic, partition), -1)
            return -1


class Producer:
    """
    Producer writes messages to topics.
    Key decisions: To which partition and to which broker
    """

    def __init__(self, broker: Broker):
        self.broker = (
            broker  # In real kafka, theres typically a leader write-only broker.
        )

    def send(self, topic_name: str, message: Message) -> tuple[int, int]:
        """
        Send a message to a topic.
        Returns (partition_id, offset)
        """
        topic = self.broker.get_topic(topic_name)
        if not topic:
            return ValueError(f"Topic {topic_name} doesn't exist")

        partition_id = self._choose_partition(topic, message.key)
        partition = topic.get_partition(partition_id)
        offset = partition.append(message)
        return partition_id, offset

    def send_batch(
        self, topic_name: str, messages: list[Message]
    ) -> list[tuple[int, int]]:
        return [self.send(topic_name, msg) for msg in messages]

    def _choose_partition(self, topic: Topic, key: str | None) -> int:
        """
        Choose partition for a message.
        Key insight: Same key always goes to same partition for ordering.
        """
        if key is None:
            # Round-robin if no key
            return random.randint(0, topic.num_partitions() - 1)
        else:
            return hash(key) % topic.num_partitions()


class Consumer:
    """
    Consumer reads messages from assigned partitions.
    Key concepts: Consumer groups, offsets, rebalancing.
    """

    def __init__(
        self, broker: Broker, group_id: str, consumer_id: str, topics: list[str]
    ):
        self.broker = broker
        self.group_id = group_id
        self.consumer_id = consumer_id
        self.topics = topics

        self.broker.register_consumer(group_id, consumer_id, topics)

    def poll(self, max_messages: int = 10) -> list[tuple[str, int, Message]]:
        """
        Poll for messages from assigned partitions.
        Returns list of (topic_name, partition_id, message)
        """
        assignments = self.broker.get_assignments(self.group_id, self.consumer_id)
        results = []

        for topic_name, partition_id in assignments:
            topic = self.broker.get_topic(topic_name)
            if not topic:
                continue

            # Get committed offset
            offset = self.broker.get_offset(self.group_id, topic_name, partition_id)

            # Read messages
            partition = topic.get_partition(partition_id)
            messages = partition.read(offset, max_messages)

            for msg in messages:
                results.append((topic_name, partition_id, msg))

        return results

    def commit(self, topic_name: str, partition_id: int, offset: int):
        """
        Commit offset after processing
        Key insight: This is how we track progress.
        """
        self.broker.commit_offset(
            self.group_id, self.consumer_id, topic_name, partition_id, offset
        )


def demo():
    print("===Simple Kafka Demo====")

    # 1. Create broker and topic
    broker = Broker()
    broker.create_topic("orders", num_partitions=3)

    # 2. Create producer
    producer = Producer(broker)

    # 3. Send messages with keys (same key -> same partition)
    print("Producer sending messages")
    messages = [
        Message(key="user1", value="Order #1 from user1"),
        Message(key="user2", value="Order #2 from user2"),
        Message(key="user1", value="Order #3 from user1"),  # Same partition as first
        Message(key="user3", value="Order #4 from user3"),
        Message(key="user2", value="Order #5 from user2"),  # Same partition as second
    ]

    for msg in messages:
        partition, offset = producer.send("orders", msg)
        print(f" Sent to partition {partition}, offset {offset}: {msg}")

    # 4. Create consumer group
    print("Creating consumer group with 2 consumers:")
    consumer1 = Consumer(broker, "order-processors", "consumer-1", ["orders"])
    consumer2 = Consumer(broker, "order-processors", "consumer-2", ["orders"])

    # 5. Poll messages
    print("Consumers polling messages:")

    # Consumer 1
    print(
        f"Consumer 1 assignments: {broker.get_assignments('order-processors', 'consumer-1')}"
    )
    msgs = consumer1.poll(max_messages=10)
    for topic, partition, msg in msgs:
        print(f"C1 read from {topic}[{partition}]: {msg}")
        consumer1.commit(topic, partition, msg.offset + 1)  # Commit next offset

    # Consumer 2
    print(
        f"Consumer 2 assignments: {broker.get_assignments('order-processors', 'consumer-2')}"
    )
    msgs = consumer2.poll(max_messages=10)
    for topic, partition, msg in msgs:
        print(f"C2 read from {topic}[{partition}]: {msg}")
        consumer2.commit(topic, partition, msg.offset + 1)

    # 6. Add more messages
    print("4. Sending more messages:")
    more_messages = [
        Message(key="user1", value="Order #6 from user1"),
        Message(key="user2", value="Order #7 from user2"),
    ]
    for msg in more_messages:
        partition, offset = producer.send("orders", msg)
        print(f"Sent to partition {partition}, offset {offset}")

    # 7. Poll again - should only get new messages
    print("5. Polling again (only new messages):")
    msgs = consumer1.poll(max_messages=10)
    for topic, partition, msg in msgs:
        print(f"C1 read: {msg}")
        consumer1.commit(topic, partition, msg.offset + 1)

    msgs = consumer2.poll(max_messages=10)
    for topic, partition, msg in msgs:
        print(f"C2 read: {msg}")
        consumer2.commit(topic, partition, msg.offset + 1)

    print("\n=== Demo Complete ===")


if __name__ == "__main__":
    demo()
