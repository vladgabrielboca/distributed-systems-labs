# Import os to access environment variables
import os
# Import time to add retry delays when connecting to RabbitMQ
import time
# Import json to parse incoming readings and format outgoing averages
import json
# Import pika to communicate with RabbitMQ
import pika


# Define the TemperatureConsumer class to process readings and calculate running averages
class TemperatureConsumer:
    # Initialize the consumer for a specific city and RabbitMQ host
    def __init__(self, city: str, host: str):
        # Store the lowercase city name for queue naming
        self.city = city.lower()
        # Store the capitalized city name for display and JSON output
        self.display_city = city.capitalize()
        # Store the RabbitMQ host address
        self.host = host
        # Define the input queue name for raw temperature readings
        self.temp_queue = f"temp_queue_{self.city}"
        # Define the output queue name for calculated running averages
        self.avg_queue = f"avg_queue_{self.city}"
        # Initialize the cumulative sum of received temperatures
        self.total_temp = 0.0
        # Initialize the counter for the total number of readings processed
        self.reading_count = 0

    # Helper method to connect to RabbitMQ with automatic retries
    def _connect(self):
        # Keep trying until the broker accepts the connection
        while True:
            try:
                # Set up connection parameters with the target host
                params = pika.ConnectionParameters(host=self.host)
                # Return an active blocking connection
                return pika.BlockingConnection(params)
            # Handle connection failure if the broker is still booting up
            except pika.exceptions.AMQPConnectionError:
                # Log waiting status and flush stdout immediately
                print(f"[{self.display_city} Consumer] Waiting for RabbitMQ...", flush=True)
                # Pause 3 seconds before trying again
                time.sleep(3)

    # Main method to consume temperatures, compute averages, and publish results
    def start_consuming(self):
        # Establish connection to RabbitMQ
        connection = self._connect()
        # Create a communication channel
        channel = connection.channel()
        # Ensure the input temperature queue exists and is durable
        channel.queue_declare(queue=self.temp_queue, durable=True)
        # Ensure the output average queue exists and is durable
        channel.queue_declare(queue=self.avg_queue, durable=True)
        # Limit unacknowledged messages to 1 at a time for fair dispatch/backpressure
        channel.basic_qos(prefetch_count=1)

        # Define the callback executed for every incoming temperature reading
        def on_temperature_received(ch, method, properties, body):
            # Decode the raw bytes and parse the JSON payload
            data = json.loads(body.decode())
            # Extract the temperature reading
            temp = data["temperature"]
            # Extract the reading timestamp
            timestamp = data["timestamp"]

            # Add the new reading to the running total
            self.total_temp += temp
            # Increment the total reading count by 1
            self.reading_count += 1
            # Calculate the updated running average
            current_avg = self.total_temp / self.reading_count

            # Log the received temperature and newly computed average
            print(
                f"[{self.display_city} Consumer] RECEIVED at {timestamp}: {temp}°C | "
                f"Computed Avg: {current_avg:.2f}°C",
                flush=True
            )

            # Serialize the updated average metrics into a JSON string
            avg_payload = json.dumps({
                "city": self.display_city,
                "average": current_avg,
                "count": self.reading_count
            })
            # Publish the computed average to the city's average queue
            ch.basic_publish(
                exchange="",
                routing_key=self.avg_queue,
                body=avg_payload,
                # Mark the message persistent so it isn't lost if RabbitMQ restarts
                properties=pika.BasicProperties(delivery_mode=2)
            )
            # Acknowledge the original temperature message so it is removed from temp_queue
            ch.basic_ack(delivery_tag=method.delivery_tag)

        # Register the callback function to consume from the temperature queue
        channel.basic_consume(
            queue=self.temp_queue,
            on_message_callback=on_temperature_received
        )

        # Log that the consumer is ready and listening
        print(f"[{self.display_city} Consumer] Waiting for messages on '{self.temp_queue}'...", flush=True)
        try:
            # Start the blocking loop to process incoming temperature messages
            channel.start_consuming()
        # Handle Ctrl+C gracefully
        except KeyboardInterrupt:
            # Log consumer shutdown
            print(f"[{self.display_city} Consumer] Shutting down...")
            # Close the RabbitMQ connection
            connection.close()


# Entry point check when running the script directly
if __name__ == "__main__":
    # Get the target city from environment variables, defaulting to "Cluj"
    city_env = os.getenv("CITY", "Cluj")
    # Get the RabbitMQ host from environment variables, defaulting to "localhost"
    host_env = os.getenv("RABBITMQ_HOST", "localhost")
    # Create an instance of TemperatureConsumer
    consumer = TemperatureConsumer(city=city_env, host=host_env)
    # Begin consuming and processing temperature messages
    consumer.start_consuming()
