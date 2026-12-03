# Asynchronous producer–consumer with RabbitMQ & docker

## 🎯 Objectives
In this lab, you will build, run, and observe a decoupled, asynchronous **Producer–Consumer** architecture across multiple Docker containers using **Python (`pika`)** and **RabbitMQ**.

By the end of this lab, you will understand:
1. How distributed services communicate asynchronously via a message broker (AMQP protocol).
2. How message persistence and acknowledgments (`basic_ack`) prevent data loss during node failures.
3. How to inspect live message queues and traffic using the RabbitMQ Management UI.

---

## 🏗️ System Architecture

The system consists of **5 Docker containers** orchestrated via Docker Compose:
* **`rabbitmq_broker`**: The central RabbitMQ server (`rabbitmq:3-management`).
* **`producer_cluj` & `producer_mures`**: Simulated IoT temperature sensors for Cluj and Mureș. They publish temperature readings every 4 seconds and listen on a background thread for running averages.
* **`consumer_cluj` & `consumer_mures`**: Worker nodes that consume readings for their respective city, compute the running average temperature, and publish the result back to the producer via a dedicated return queue.

```text
+---------------+   temp_queue_cluj    +---------------+

|               | -------------------> |               |
| producer_cluj |                      | consumer_cluj |
|               | <------------------- |               |
+---------------+    avg_queue_cluj    +---------------+

+----------------+  temp_queue_mures   +----------------+

|                | ------------------> |                |
| producer_mures |                     | consumer_mures |
|                | <------------------ |                |
+----------------+   avg_queue_mures   +----------------+
```

---

## 🚀 Part 1: Launching the Lab Environment

1. Click the green **`<> Code`** button at the top of this GitHub repository.
2. Select the **Codespaces** tab and click **Create codespace on main**.
3. Wait 1–2 minutes for your cloud VS Code environment (with Python and Docker pre-installed) to initialize.

---

## ▶️ Part 2: Starting the Distributed System

1. Open the VS Code terminal (`Ctrl + ~` or **Terminal → New Terminal**).
2. Build the images and start all 5 containers:
   ```bash
   docker compose up --build
   ```
3. Observe the interleaved logs in your terminal:
   * Each producer sends a temperature (`--> SENT`).
   * Each consumer receives it, computes the running average, and sends it back.
   * Each producer receives the updated average (`<-- FEEDBACK`).

---

## 🔍 Part 3: Inspecting the Queues (RabbitMQ Web UI)

1. In VS Code, click the **Ports** tab (next to the **Terminal** tab at the bottom).
2. Locate port **`15672`** (*RabbitMQ Management UI*) and click the **Globe icon** (Open in Browser).
3. Log in with the default credentials:
   * **Username:** `guest`
   * **Password:** `guest`
4. Navigate to the **Queues and Streams** tab at the top. You should see four active queues:
   * `temp_queue_cluj` & `avg_queue_cluj`
   * `temp_queue_mures` & `avg_queue_mures`
5. Click on any queue name to view real-time message rates, consumer counts, and unacknowledged messages.

---

## 🧪 Part 4: Hands-On Experiments & Exercises

Open a **second terminal tab** in VS Code (click the **`+`** icon on the top-right of the terminal panel) while leaving your logs running in the first tab.

### Exercise 1: Fault Tolerance & Message Buffering
What happens in a distributed system when a consumer node crashes while sensors keep producing data?

1. Stop the Cluj consumer container:
   ```bash
   docker stop consumer_cluj
   ```
2. Watch your first terminal tab and the RabbitMQ Web UI (`Queues and Streams` → `temp_queue_cluj`):
   * Notice that `producer_cluj` continues sending temperatures without crashing (temporal decoupling).
   * Notice the **Ready** message count climbing in `temp_queue_cluj`.
3. Inspect a queued message without removing it:
   * In the RabbitMQ UI, click **`temp_queue_cluj`** → expand **Get messages**.
   * Set *Ack Mode* to **`Nack message requeue true`** and click **Get Message(s)** to view the raw JSON payload sitting in the broker.
4. Restart the consumer:
   ```bash
   docker start consumer_cluj
   ```
5. Observe how `consumer_cluj` immediately processes all backlogged messages and updates `producer_cluj` with the running average.

> **Question 1:** Why did `producer_cluj` continue working normally while `consumer_cluj` was offline? What happens to the consumer's in-memory running average (`total_temp` and `reading_count`) when the container restarts?

---

### Exercise 2: Message Acknowledgments (`basic_ack`)
Open `src/consumer.py` and locate line 57:
```python
ch.basic_ack(delivery_tag=method.delivery_tag)
```
> **Question 2:** What would happen if `consumer_cluj` crashed *after* receiving a message from RabbitMQ, but *before* executing `ch.basic_ack(...)`? (Hint: Look at `basic_qos(prefetch_count=1)` and manual acknowledgments in AMQP.)

---

### Exercise 3: Code Modification — Add a Third City (`Brasov`)
Modify the project so that a third sensor and consumer pair runs for **Brașov**:
1. Update `docker-compose.yml` to add two new services: `producer_brasov` and `consumer_brasov` with `CITY=Brasov`.
2. Notice whether you need to change a single line of Python code in `src/producer.py` or `src/consumer.py`.
3. Rebuild and run:
   ```bash
   docker compose up --build
   ```
4. Verify in the RabbitMQ Web UI that `temp_queue_brasov` and `avg_queue_brasov` appear and exchange messages.

---

## 🧹 Cleanup
When you finish the lab:
1. Press `Ctrl + C` in the terminal running Docker Compose, then remove the containers:
   ```bash
   docker compose down
   ```
2. Go to [://github.com](https://://github.com), click the **`...`** menu next to your Codespace, and select **Stop codespace** so you do not consume your monthly free hours.
