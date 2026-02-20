# 🐰 RabbitMQ Learning Project

A comprehensive guide to understanding RabbitMQ concepts with practical Python examples demonstrating message queuing, exchanges, and routing patterns.

## 📋 Table of Contents

- [What is RabbitMQ?](#what-is-rabbitmq)
- [Core Concepts](#core-concepts)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Basic Examples](#basic-examples)
- [Exchange Types](#exchange-types)
- [Running the Simulation](#running-the-simulation)
- [RabbitMQ Management](#rabbitmq-management)

---

## 🤔 What is RabbitMQ?

**RabbitMQ** is an open-source message broker that implements the Advanced Message Queuing Protocol (AMQP). It acts as a middleman for messaging, allowing applications to communicate by sending and receiving messages through queues.

### Key Benefits:
- **Decoupling**: Producers and consumers don't need to know about each other
- **Reliability**: Messages are persisted and acknowledged
- **Scalability**: Distribute workload across multiple consumers
- **Flexibility**: Multiple routing patterns for different use cases

---

## 🧩 Core Concepts

### 1. **Producer**
An application that sends messages to RabbitMQ.

### 2. **Consumer**
An application that receives messages from RabbitMQ.

### 3. **Queue**
A buffer that stores messages. Messages are stored in queues until consumed.

### 4. **Exchange**
Receives messages from producers and routes them to queues based on rules.

### 5. **Binding**
A link between an exchange and a queue with routing rules.

### 6. **Routing Key**
A message attribute used by exchanges to route messages to queues.

### 7. **Message Acknowledgment**
Confirmation from consumer that a message was processed successfully.

### 8. **Durability**
Ensures messages and queues survive RabbitMQ server restarts.

---

## 📁 Project Structure

```
rabit/
├── producer.py                          # Basic producer example
├── consumer.py                          # Basic consumer example
├── dur.py                              # Durability example
├── exchange_types/                     # Exchange type examples
│   ├── rabbitmq_simulation.py         # All-in-one simulation
│   ├── direct_exchange_producer.py    # Direct exchange producer
│   ├── direct_exchange_consumer_error.py
│   ├── direct_exchange_consumer_info.py
│   ├── fanout/
│   │   ├── fanout_exchange_producer.py
│   │   ├── fanout_exchange_consumer_1.py
│   │   └── fanout_exchange_consumer_2.py
│   └── topic/
│       ├── topic_exchange_producer.py
│       ├── topic_exchange_consumer_critical.py
│       └── topic_exchange_consumer_all.py
└── README.md
```

---

## ✅ Prerequisites

- Python 3.7+
- RabbitMQ Server
- `pika` library (Python RabbitMQ client)

---

## 🚀 Installation

### 1. Install RabbitMQ Server

**Ubuntu/Debian:**
```bash
sudo apt-get update
sudo apt-get install rabbitmq-server
sudo systemctl start rabbitmq-server
sudo systemctl enable rabbitmq-server
```

**macOS:**
```bash
brew install rabbitmq
brew services start rabbitmq
```

**Windows:**
Download and install from [RabbitMQ official website](https://www.rabbitmq.com/download.html)

### 2. Enable RabbitMQ Management Plugin (Optional but Recommended)
```bash
sudo rabbitmq-plugins enable rabbitmq_management
```
Access UI at: `http://localhost:15672` (default credentials: guest/guest)

### 3. Install Python Dependencies
```bash
pip install pika
```

---

## 📝 Basic Examples

### Simple Producer-Consumer

**Run Consumer (Terminal 1):**
```bash
python consumer.py
```

**Run Producer (Terminal 2):**
```bash
python producer.py
```

### Check Messages via CLI
```bash
rabbitmqadmin get queue=hello count=1
```

---

## 🔀 Exchange Types

RabbitMQ supports four types of exchanges, each with different routing behavior:

### 1. **Direct Exchange** 🎯
Routes messages to queues based on **exact routing key match**.

**Use Case:** Log messages routing (errors to error queue, info to info queue)

**Example:**
```bash
# Terminal 1
python exchange_types/direct_exchange_consumer_error.py

# Terminal 2
python exchange_types/direct_exchange_consumer_info.py

# Terminal 3
python exchange_types/direct_exchange_producer.py
```

**How it works:**
- Message with routing key `error` → `error_queue`
- Message with routing key `info` → `info_queue`
- Message with routing key `warning` → `info_queue`

---

### 2. **Fanout Exchange** 📢
Broadcasts messages to **ALL bound queues**, ignoring routing keys.

**Use Case:** System-wide notifications, broadcasting updates

**Example:**
```bash
# Terminal 1
python exchange_types/fanout/fanout_exchange_consumer_1.py

# Terminal 2
python exchange_types/fanout/fanout_exchange_consumer_2.py

# Terminal 3
python exchange_types/fanout/fanout_exchange_producer.py
```

**How it works:**
- One message sent → ALL consumers receive it
- Perfect for pub/sub pattern

---

### 3. **Topic Exchange** 🎯📋
Routes messages based on **pattern matching** with routing keys.

**Use Case:** Complex routing scenarios (e.g., log filtering by facility and severity)

**Example:**
```bash
# Terminal 1
python exchange_types/topic/topic_exchange_consumer_critical.py

# Terminal 2
python exchange_types/topic/topic_exchange_consumer_all.py

# Terminal 3
python exchange_types/topic/topic_exchange_producer.py
```

**Wildcards:**
- `*` (star) - matches exactly **one** word
- `#` (hash) - matches **zero or more** words

**How it works:**
- Routing key: `app.critical.database`
  - Matches pattern: `*.critical.*` ✅
  - Matches pattern: `#` ✅
  - Matches pattern: `app.*` ❌ (needs 3 words)

- Routing key: `app.info.startup`
  - Matches pattern: `*.critical.*` ❌
  - Matches pattern: `#` ✅
  - Matches pattern: `app.#` ✅

---

### 4. **Headers Exchange** 📋
Routes based on message header attributes instead of routing keys (not covered in this project).

---

## 🎬 Running the Simulation

Run all three exchange types simultaneously in a single script:

```bash
python exchange_types/rabbitmq_simulation.py
```

**What it does:**
- Sets up Direct, Fanout, and Topic exchanges
- Creates multiple producers and consumers
- Runs them concurrently using threading
- Shows real-time message routing with colored output
- Automatically stops after 15 seconds

**Output includes:**
- Timestamped messages
- Color-coded exchange types
- Routing key information
- Consumer identification

---

## 🛠️ RabbitMQ Management

### Using RabbitMQ Management UI

1. **Access the UI:**
   ```
   http://localhost:15672
   ```
   Default credentials: `guest` / `guest`

2. **Features:**
   - View queues, exchanges, and bindings
   - Monitor message rates
   - Peek at messages without consuming
   - Purge queues
   - Create/delete queues and exchanges

### Using CLI Tools

**List queues:**
```bash
rabbitmqctl list_queues
```

**List exchanges:**
```bash
rabbitmqctl list_exchanges
```

**List bindings:**
```bash
rabbitmqctl list_bindings
```

**Peek at messages:**
```bash
rabbitmqadmin get queue=hello count=5
```

**Purge a queue:**
```bash
rabbitmqadmin purge queue=hello
```

**Delete a queue:**
```bash
rabbitmqadmin delete queue name=hello
```

---

## 🔑 Key Concepts Explained

### Message Durability

**Durable Queue:**
```python
channel.queue_declare(queue='hello', durable=True)
```
Queue survives RabbitMQ restart.

**Persistent Message:**
```python
channel.basic_publish(
    exchange='',
    routing_key='hello',
    body='Hello World!',
    properties=pika.BasicProperties(delivery_mode=2)  # Persistent
)
```
Message is saved to disk.

### Message Acknowledgment

**Manual Acknowledgment:**
```python
def callback(ch, method, properties, body):
    print(f"Received: {body}")
    ch.basic_ack(delivery_tag=method.delivery_tag)  # Acknowledge

channel.basic_consume(queue='hello', on_message_callback=callback, auto_ack=False)
```

**Benefits:**
- Ensures message is processed before removal
- If consumer crashes, message is redelivered
- Prevents message loss

### Fair Dispatch (QoS)

```python
channel.basic_qos(prefetch_count=1)
```
Distributes messages evenly among consumers instead of round-robin.

---

## 📊 Exchange Type Comparison

| Feature | Direct | Fanout | Topic |
|---------|--------|--------|-------|
| **Routing** | Exact key match | Broadcast all | Pattern match |
| **Use Case** | Task distribution | Notifications | Complex routing |
| **Routing Key** | Required | Ignored | Required |
| **Wildcards** | No | No | Yes (`*`, `#`) |
| **Performance** | Fast | Fastest | Moderate |

---

## 🎓 Learning Path

1. **Start with basics:**
   - Run `producer.py` and `consumer.py`
   - Understand queue, producer, consumer concepts

2. **Explore Direct Exchange:**
   - Run direct exchange examples
   - Understand routing keys

3. **Try Fanout Exchange:**
   - See broadcast behavior
   - Compare with direct exchange

4. **Master Topic Exchange:**
   - Learn wildcard patterns
   - Experiment with different routing keys

5. **Run the simulation:**
   - See all exchanges working together
   - Understand real-world scenarios

---

## 🐛 Troubleshooting

### Connection Refused
```
pika.exceptions.AMQPConnectionError
```
**Solution:** Ensure RabbitMQ server is running:
```bash
sudo systemctl status rabbitmq-server
sudo systemctl start rabbitmq-server
```

### Queue Not Found
**Solution:** Run producer first to create the queue, or declare queue in consumer.

### Messages Not Being Consumed
**Solution:** Check if consumer is running and queue name matches.

---

## 📚 Additional Resources

- [RabbitMQ Official Documentation](https://www.rabbitmq.com/documentation.html)
- [RabbitMQ Tutorials](https://www.rabbitmq.com/getstarted.html)
- [Pika Documentation](https://pika.readthedocs.io/)
- [AMQP Protocol](https://www.amqp.org/)

---

## 🤝 Contributing

Feel free to add more examples or improve existing ones!

---

## 📄 License

This project is for educational purposes.

---

**Happy Learning! 🐰✨**

