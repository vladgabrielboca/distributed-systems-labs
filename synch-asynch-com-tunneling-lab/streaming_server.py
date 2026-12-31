import random
import time
from concurrent import futures

import grpc
import streaming_pb2
import streaming_pb2_grpc


class SensorService(streaming_pb2_grpc.SensorServiceServicer):
    def UploadTemperatures(self, request_iterator, context):
        # Client-streaming: consume every reading, then return one summary.
        total = 0.0
        count = 0
        for reading in request_iterator:
            print(f"Sensor {reading.sensor_id}: {reading.celsius:.2f} C", flush=True)
            total += reading.celsius
            count += 1
        average = total / count if count else 0.0
        print(f"Received {count} readings; average = {average:.2f} C", flush=True)
        return streaming_pb2.AverageTemperature(count=count, average_celsius=average)


class MarketService(streaming_pb2_grpc.MarketServiceServicer):
    def WatchPrices(self, request, context):
        # Exercise 2: allow up to 100 updates, one every 0.5 seconds.
        count = max(0, min(request.updates, 100))
        price = 100.0
        for sequence in range(1, count + 1):
            # gRPC flips is_active() to False when the client cancels or the
            # deadline expires, so the generator stops before the next tick.
            if not context.is_active():
                print("Subscription cancelled.", flush=True)
                break
            price = max(0.01, price + random.uniform(-1.5, 1.5))
            yield streaming_pb2.StockPrice(
                symbol=request.symbol, price=round(price, 2), sequence=sequence
            )
            print(f"Sent tick #{sequence} for {request.symbol}", flush=True)
            time.sleep(0.5)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    streaming_pb2_grpc.add_SensorServiceServicer_to_server(
        SensorService(), server
    )
    streaming_pb2_grpc.add_MarketServiceServicer_to_server(
        MarketService(), server
    )
    port = server.add_insecure_port("[::]:50052")
    if port == 0:
        raise RuntimeError("Could not bind port 50052")
    server.start()
    print("Streaming server listening on 50052", flush=True)
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        server.stop(0)


if __name__ == "__main__":
    serve()
