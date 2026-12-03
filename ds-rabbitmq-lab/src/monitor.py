# Import json to parse incoming message payloads
import json
# Import pika to connect and subscribe to RabbitMQ queues
import pika


# Define the function that runs the live monitoring dashboard
def start_monitor():
    # Connect to the RabbitMQ broker running locally on default AMQP port 5672
    connection = pika.BlockingConnection(pika.ConnectionParameters(host="localhost", port=5672))
    # Open a communication channel on the connection
    channel = connection.channel()

    # List the average queues for both Cluj and Mures to monitor
    queues = ["avg_queue_cluj", "avg_queue_mures"]
    # Loop through each queue name in the list
    for q in queues:
        # Ensure the queue exists and is marked durable
        channel.queue_declare(queue=q, durable=True)

    # Define the callback triggered whenever an average update arrives from either queue
    def on_message(ch, method, properties, body):
        # Decode the byte message and deserialize the JSON string into a Python dict
        data = json.loads(body.decode())
        # Format and print the city, running average, and sample count in aligned columns
        print(
            f"[LIVE MONITOR] {data['city']:<6} | "
            f"Avg: {data['average']:>6.2f}°C | "
            f"Samples: {data['count']}"
        )
        # Acknowledge receipt so RabbitMQ removes the message from the queue
        ch.basic_ack(delivery_tag=method.delivery_tag)

    # Loop through both queues to register the consumer callback
    for q in queues:
        # Subscribe to each queue on the same channel using the shared callback
        channel.basic_consume(queue=q, on_message_callback=on_message)

    # Inform the user that the monitor is active and waiting for data
    print("Connected to Docker RabbitMQ on localhost:5672. Listening for averages (Ctrl+C to stop)...")
    try:
        # Enter the blocking loop to process incoming messages indefinitely
        channel.start_consuming()
    # Catch Ctrl+C to exit cleanly
    except KeyboardInterrupt:
        # Print a clean stop message on a new line
        print("\nMonitor stopped.")
        # Close the connection to RabbitMQ
        connection.close()


# Entry point check when running the script directly
if __name__ == "__main__":
    # Start the live monitor
    start_monitor()
