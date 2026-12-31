# Distributed Systems Introductory Lab: gRPC with Python

## Overview
This introductory laboratory introduces **Remote Procedure Calls (RPC)** using **gRPC** and **Protocol Buffers** in Python. Unlike distributed multi-node setups, all services and clients in this lab run locally inside a **single Google Colab virtual machine** over `localhost`, allowing you to focus on service contracts, serialization, and streaming semantics before introducing network tunneling.

You will implement and test three core gRPC communication patterns:
1. **Unary RPC (`ExampleService` on port `50051`):** Standard request-response calls (`GetMessage` and `SendMessage`).
2. **Client-Side Streaming (`SensorService.UploadTemperatures` on port `50052`):** A sensor generator streams multiple readings (`yield`), and the server returns a single computed average.
3. **Server-Side Streaming (`MarketService.WatchPrices` on port `50052`):** A client subscribes with one request, and the server yields a sequence of simulated stock price updates over HTTP/2.

---

## Repository Contents
* `grpc_intro_lab.ipynb` *(rename to match your `.ipynb` filename)* – Self-contained Google Colab notebook covering environment setup, `.proto` compilation, background server management, client execution, and automated assertion tests.

---

## How to Run the Lab
1. **Create Your Copy:** Click **Use this template** (or fork/download the repository) to create your own working copy.
2. **Open in Google Colab:** Upload the `.ipynb` file to [Google Colab](https://google.com) or open it directly via GitHub integration.
3. **Execute Step-by-Step:** Run the cells sequentially from top to bottom (or select **Runtime -> Run all** for a complete demonstration):
   * **Sections 1–2:** Review Python generators (`yield`) and install compatible `grpcio`, `grpcio-tools`, and `protobuf` packages.
   * **Sections 3–4:** Compile `example.proto`, start the unary server on port `50051`, run `client.py`, and verify with unit assertions.
   * **Sections 5–7:** Compile `streaming.proto`, launch the streaming server on port `50052`, test client/server streaming, and run the automated test suite.
   * **Section 8:** Run the cleanup cell to safely terminate the background server processes.

---

## Exercises & Deliverables
Complete the tasks and discussion questions outlined at the end of the notebook:
1. **Bidirectional Streaming Extension:** Extend `streaming.proto` and the server/client code with a fourth RPC (`Chat(stream ChatMessage) returns (stream ChatMessage)`) where both client and server send and receive messages concurrently over one HTTP/2 connection.
2. **Fault Handling Observation:** Stop one of the background servers mid-execution and observe the resulting `grpc.RpcError` and timeout behavior on the client.
3. **Conceptual Review:** Answer the review questions in **Section 8** regarding `.proto` code generation, `yield` directionality, HTTP/2 framing vs. HTTP callbacks, and what changes are required to run the client and server on separate machines (leading into **Lab 1 Part 2: ngrok Tunneling**).
