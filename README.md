# Simple-Kafka

A simple implementation of Apache Kafka core concepts in Python, demonstrating:

- **Topics and Partitions**: Ordered, immutable message logs
- **Producers**: Message publishing with partition selection
- **Consumers**: Message consumption with consumer groups
- **Consumer Groups**: Load balancing and partition assignment
- **Offsets**: Progress tracking and crash recovery
- **Rebalancing**: Dynamic partition assignment

## Features

- Thread-safe partition operations using locks
- Key-based partition routing for message ordering
- Round-robin partition assignment for consumer groups
- Offset management for consumer groups
- Consumer group rebalancing

## Usage

```bash
python simple_kafka.py
```

## Concepts Explained

This implementation demonstrates core Kafka concepts:

- **Partitions**: Append-only logs that guarantee ordering within a partition
- **Keys**: Messages with the same key go to the same partition
- **Consumer Groups**: Multiple consumers working together to process messages
- **Offsets**: Track reading position per consumer group (not per consumer)
- **Rebalancing**: Redistribute partitions when consumers join/leave
