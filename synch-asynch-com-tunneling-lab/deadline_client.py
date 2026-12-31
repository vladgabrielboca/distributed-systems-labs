"""Exercise 2 client: request 100 ticks with a strict 2.0s deadline."""

import os

import grpc
import streaming_pb2
import streaming_pb2_grpc

TARGET = os.environ.get("GRPC_TARGET", "localhost:50052")


def main():
    with grpc.insecure_channel(TARGET) as channel:
        stub = streaming_pb2_grpc.MarketServiceStub(channel)
        request = streaming_pb2.StockRequest(symbol="LAB", updates=100)
        try:
            # The deadline is absolute for the whole streaming RPC.
            responses = stub.WatchPrices(request, timeout=2.0)
            for tick in responses:
                print(
                    f"#{tick.sequence}: {tick.symbol} = {tick.price:.2f}",
                    flush=True,
                )
        except grpc.RpcError as error:
            print(
                f"RPC ended: {error.code().name} - {error.details()}",
                flush=True,
            )


if __name__ == "__main__":
    main()
