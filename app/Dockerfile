FROM python:3.12-slim

# installing OS networking tools
# iptables- congifure per-link network drops
# iproute2: debugging
# iplink: display + manage netwrok interfaces
RUN apt-get update && apt-get install -y --no-install-recommends iptables iproute2 \
    && rm -rf /var/lib/apt/lists/* \
    && (update-alternatives --set iptables /usr/sbin/iptables-legacy || true)

RUN pip install --no-cache-dir grpcio grpcio-tools numpy docker
WORKDIR /app
COPY . /app
# generate the gRPC stubs (raft_pb2.py, raft_pb2_grpc.py)
RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. raft.proto