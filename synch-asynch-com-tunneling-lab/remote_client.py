
# for compilation
#python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. streaming.proto

import grpc
import random
import time

# Python modules generated from streaming.proto
import streaming_pb2
import streaming_pb2_grpc


# Replace this address with the one printed by ngrok.
# Do not include "tcp://".
SERVER_ADDRESS = "2.tcp.us-cal-1.ngrok.io:24697"

def temperature_generator():
    """Generate five simulated temperature measurements."""

    for i in range(5):
        temperature = round(random.uniform(18, 30), 2)

        print(f"Sending temperature: {temperature} °C")

        # yield sends a new message into the gRPC stream.
        yield streaming_pb2.TemperatureReading(
            sensor_id="WindowsSensor",
            celsius=temperature
        )

        #stime.sleep(0.15)


def main():
    # Create a channel to the remote Colab server through ngrok.
    with grpc.insecure_channel(SERVER_ADDRESS) as channel:

        try:
            # Check whether the server is reachable.
            grpc.channel_ready_future(channel).result(timeout=15)
            print("Connected to gRPC server!")

            # --- CLIENT STREAMING ---
            # Send many temperature readings to the server.
            sensor = streaming_pb2_grpc.SensorServiceStub(channel)

            result = sensor.UploadTemperatures(
                temperature_generator(),
                timeout=30
            )

            print(f"Measurements: {result.count}")
            print(f"Average: {result.average_celsius:.2f} °C")

            # --- SERVER STREAMING ---
            # Subscribe to simulated stock price updates.
            market = streaming_pb2_grpc.MarketServiceStub(channel)

            request = streaming_pb2.StockRequest(
                symbol="AAPL",
                updates=5
            )

            for price in market.WatchPrices(request, timeout=30):
                print(
                    f"Stock {price.symbol} | "
                    f"Update {price.sequence} | "
                    f"Price ${price.price:.2f}"
                )

        except grpc.RpcError as error:
            print("gRPC error:", error.code())
            print("Details:", error.details())
        except grpc.FutureTimeoutError:
            print("Connection timed out. Check the ngrok address.")


if __name__ == "__main__":
    main()
