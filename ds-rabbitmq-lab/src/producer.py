# Import os to read environment variables (like CITY and RABBITMQ_HOST)
import os
# Import time to pause execution between readings and format timestamps
import time
# Import json to serialize and deserialize message payloads
import json
# Import random to simulate sensor temperature readings
import random
# Import threading to run the feedback listener concurrently with the sensor loop
import threading
# Import pika, the Python client library for RabbitMQ
import pika


# Define the TemperatureProducer class to simulate a city temperature sensor
class TemperatureProducer:
    # Initialize the producer with a city name and RabbitMQ host address
    def __init__(self, city: str, host: str):
        # Store the lowercase city name for standardized queue naming
        self.city = city.lower()
        # Store the capitalized city name for clean log output
        self.display_city = city.capitalize()
        # Store the RabbitMQ broker hostname or IP
        self.host = host
        # Define the queue name for outgoing raw temperature readings
        self.temp_queue = f"temp_queue_{self.city}"
        # Define the queue name for incoming computed averages
        self.avg_queue = f"avg_queue_{self.city}"

    # Helper method to establish a resilient connection to RabbitMQ
    def _connect(self):
        # Loop indefinitely until a connection succeeds
        while True:
            try:
                # Configure connection parameters using the target host
                params = pika.ConnectionParameters(host=self.host)
                # Attempt to open and return a blocking connection to RabbitMQ
                return pika.BlockingConnection(params)
            # Catch connection errors if RabbitMQ is not ready yet
            except pika.exceptions.AMQPConnectionError:
                # Print a waiting message and flush stdout immediately (useful in Docker)
                print(f"[{self.display_city} Producer] Waiting for RabbitMQ...", flush=True)
                # Wait 3 seconds before retrying the connection
                time.sleep(3)

    # Method executed in a background thread to listen for computed average feedback
    def listen_for_averages(self):
        # Open a dedicated RabbitMQ connection for this thread (pika isn't thread-safe)
        connection = self._connect()
        # Create a communication channel on the connection
        channel = connection.channel()
        # Declare the average queue as durable so messages survive broker restarts
        channel.queue_declare(queue=self.avg_queue, durable=True)

        # Define the callback function triggered whenever an average message arrives
        def callback(ch, method, properties, body):
            # Decode the UTF-8 byte payload and parse it from JSON into a dictionary
            data = json.loads(body.decode())
            # Log the running average and total reading count to the console
            print(
                f"[{self.display_city} Producer] <-- FEEDBACK: Running Avg = "
                f"{data['average']:.2f}°C (over {data['count']} readings)",
                flush=True
            )
            # Send a manual acknowledgment so RabbitMQ removes the message from the queue
            ch.basic_ack(delivery_tag=method.delivery_tag)

        # Register the callback function to consume messages from the average queue
        channel.basic_consume(queue=self.avg_queue, on_message_callback=callback)
        # Start the blocking event loop to listen for incoming average messages
        channel.start_consuming()

    # Main method to start generating and publishing temperature readings
    def start_producing(self, interval: float = 4.0):
        # Create a daemon thread to run listen_for_averages in the background
        listener_thread = threading.Thread(target=self.listen_for_averages, daemon=True)
        # Start the background listener thread
        listener_thread.start()

        # Open a separate connection for publishing temperature data
        connection = self._connect()
        # Create a communication channel on the publishing connection
        channel = connection.channel()
        # Declare the temperature queue as durable to ensure it exists
        channel.queue_declare(queue=self.temp_queue, durable=True)

        # Log that the sensor is active and specify the target queue
        print(f"[{self.display_city} Producer] Sensor online. Publishing to '{self.temp_queue}'...", flush=True)

        try:
            # Continuously generate and send temperature readings
            while True:
                # Generate a random float between -2.0 and 12.0, rounded to 2 decimal places
                temperature = round(random.uniform(-2.0, 12.0), 2)
                # Build a JSON string containing the city, temperature, and current time
                payload = json.dumps({
                    "city": self.display_city,
                    "temperature": temperature,
                    "timestamp": time.strftime("%H:%M:%S")
                })

                # Publish the message to the default exchange routed directly to temp_queue
                channel.basic_publish(
                    exchange="",
                    routing_key=self.temp_queue,
                    body=payload,
                    # Set delivery_mode=2 to make the message persistent on disk
                    properties=pika.BasicProperties(delivery_mode=2)
                )
                # Log the sent temperature value
                print(f"[{self.display_city} Producer] --> SENT: {temperature}°C", flush=True)
                # Wait for the specified interval (default 4 seconds) before the next reading
                time.sleep(interval)
        # Gracefully handle Ctrl+C interruption
        except KeyboardInterrupt:
            # Print shutdown notification
            print(f"[{self.display_city} Producer] Shutting down...")
            # Close the RabbitMQ connection cleanly
            connection.close()


# Entry point check when running the script directly
if __name__ == "__main__":
    # Read the CITY environment variable, defaulting to "Cluj" if unset
    city_env = os.getenv("CITY", "Cluj")
    # Read the RABBITMQ_HOST environment variable, defaulting to "localhost"
    host_env = os.getenv("RABBITMQ_HOST", "localhost")
    # Instantiate the TemperatureProducer with the configured city and host
    producer = TemperatureProducer(city=city_env, host=host_env)
    # Start producing readings every 4.0 seconds
    producer.start_producing(interval=4.0)
