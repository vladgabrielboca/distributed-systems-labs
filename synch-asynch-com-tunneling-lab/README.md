# gRPC Streaming & Tunneling with ngrok

## Overview
In this laboratory, you will build and test a distributed **gRPC** system operating across isolated virtual machines (separate Google Colab runtimes and/or a local machine). Because cloud runtimes and local machines sit behind NATs and firewalls without public IP addresses, we use an **ngrok TCP tunnel** to expose a native **HTTP/2** gRPC server over the public internet.

You will explore two core gRPC streaming communication patterns defined via **Protocol Buffers (`streaming.proto`)**:
1. **Client-Side Streaming (`SensorService.UploadTemperatures`):** A remote sensor streams multiple temperature readings (`yield`) over a single RPC connection, and the server aggregates them to return a single summary (`AverageTemperature`).
2. **Server-Side Streaming (`MarketService.WatchPrices`):** A client sends a single subscription request (`StockRequest`), and the server streams back a sequence of synthetic stock price ticks (`StockPrice`) over time without requiring a separate webhook or callback server.

---

## Repository Contents
* `ngrok_server.ipynb` – **(Runtime A)** Compiles `streaming.proto`, starts the multi-threaded gRPC server on local port `50052`, and opens a public `tcp://` tunnel via `pyngrok`.
* `ngrok_client.ipynb` – **(Runtime B)** Connects to the server's public ngrok TCP endpoint from a separate Colab runtime to run client-streaming, server-streaming, and automated assertion tests.
* `remote_client.py` – A standalone Python script for running the gRPC client directly from your local machine (e.g., Windows/Linux/macOS) against the remote Colab server.

---

## Prerequisites
1. **Google Colab** (two separate browser tabs/runtimes: one for the server, one for the client).
2. **ngrok Account & Authtoken:**
   * Sign up at [ngrok.com](https://ngrok.com) and retrieve your authtoken from the [ngrok Dashboard](https://ngrok.com).
   * *Note:* Ensure your ngrok account is eligible for **TCP endpoints** (free accounts may require adding a payment method for TCP tunnel verification).
3. *(Optional)* **Local Python 3.10+** environment if running `remote_client.py` outside of Colab.

---

## Lab Instructions

### Part 1: Launch the gRPC Server & ngrok TCP Tunnel (Runtime A)
1. Open `ngrok_server.ipynb` in Google Colab.
2. Run **Sections 1–6** to install `grpcio`/`protobuf`, write and compile `streaming.proto`, and start `streaming_server.py` in the background on port `50052`.
3. In **Section 7**, uncomment the `getpass` lines (or configure your token securely) and enter your ngrok authtoken. **Never hardcode your authtoken into a notebook you commit to GitHub.**
4. Run **Section 8** to start `tunnel.py`. Copy the generated public TCP endpoint printed in the output:
   ```text
   COPY TO CLIENT NOTEBOOK: tcp://<region>.tcp.ngrok.io:<port>
   ```
   *(Important: Use a `tcp://` tunnel, **not** an `http://` tunnel, so native HTTP/2 framing is preserved.)*

### Part 2: Run the Colab gRPC Client (Runtime B)
1. Open `ngrok_client.ipynb` in a **different** Google Colab runtime (verify via `!hostname` that the container ID differs from Runtime A).
2. Run **Sections 1–4** to generate the matching `streaming_pb2.py` and `streaming_pb2_grpc.py` stubs.
3. Run **Section 5** and paste the full `tcp://hostname:port` URL from Runtime A when prompted.
4. Run **Sections 6–9** to:
   * Verify raw TCP and gRPC HTTP/2 channel readiness.
   * Stream simulated sensor temperatures (`temperature_client.py`).
   * Subscribe to server-streamed stock ticks (`stock_client.py`).
   * Execute the unit test suite (`assert` checks for empty streams, averages, and sequence ordering).

### Part 3: Run the Local Standalone Client (`remote_client.py`)
1. On your local machine, install the dependencies and compile the `.proto` file (copy `streaming.proto` from the notebook):
   ```bash
   pip install grpcio grpcio-tools protobuf
   python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. streaming.proto
   ```
2. Open `remote_client.py` and update `SERVER_ADDRESS` with the ngrok host and port (**without** the `tcp://` prefix):
   ```python
   SERVER_ADDRESS = "2.tcp.us-cal-1.ngrok.io:24697"
   ```
3. Run the script and observe the output in both your local terminal and Runtime A's `server.log`:
   ```bash
   python remote_client.py
   ```

### Part 4: Cleanup
When finished, run **Section 10** in `ngrok_server.ipynb` to cleanly terminate `tunnel.py` and `streaming_server.py`.

---

## Additional Exercises

Complete the following exercises by extending `streaming.proto`, `streaming_server.py`, and your client code. Submit your modified code, terminal/notebook outputs, and brief explanations.

### Exercise 1: Bidirectional Streaming (`rpc LiveAlertMonitor`)
* **Context:** The current lab implements client-streaming and server-streaming separately. However, gRPC over HTTP/2 natively supports full-duplex **bidirectional streaming**, where both client and server read and write to independent streams simultaneously.
* **Task:** 
  1. Add a new RPC method `rpc MonitorTemperatures(stream TemperatureReading) returns (stream TemperatureAlert)` to `streaming.proto`.
  2. Implement the server handler so that as each `TemperatureReading` arrives, the server immediately yields a `TemperatureAlert` back to the client whenever `celsius > 28.0` (without waiting for the client stream to finish).
  3. Update `remote_client.py` (using a background thread or `grpc.aio` async client) to send 15 readings with a `0.5s` delay while printing incoming alerts in real time.

### Exercise 2: Concurrency, Deadlines, and Stream Cancellation
* **Context:** In distributed systems, slow consumers or network stalls can exhaust server worker threads (`ThreadPoolExecutor(max_workers=10)`). Notice that `WatchPrices` already checks `if not context.is_active():`.
* **Task:**
  1. Modify `WatchPrices` on the server to allow up to `100` updates with a `0.5s` sleep per tick.
  2. From your client, invoke `WatchPrices` with a strict gRPC deadline (`timeout=2.0`).
  3. Inspect `server.log` in `ngrok_server.ipynb`. Verify and explain how gRPC propagates the `DEADLINE_EXCEEDED` cancellation across the ngrok TCP tunnel so the server stops generating prices early (`Subscription cancelled.`).

### Exercise 3: Resilient Reconnection & Fault Tolerance Across Tunnel Restarts
* **Context:** Ephemeral tunnels (like free ngrok endpoints) can drop or change ports if the tunnel agent restarts (`UNAVAILABLE` status code).
* **Task:**
  1. Wrap the RPC calls in `remote_client.py` with a retry loop that specifically catches `grpc.RpcError` when `error.code() == grpc.StatusCode.UNAVAILABLE`.
  2. Implement **exponential backoff with jitter** (e.g., waiting `1s`, `2s`, `4s`...).
  3. While `remote_client.py` is running a slow stream (`time.sleep(1)` between readings), restart `streaming_server.py` (Section 6 of the server notebook) while keeping the ngrok tunnel alive. Capture the logs showing the client detecting the outage and recovering automatically.
