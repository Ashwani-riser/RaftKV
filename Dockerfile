
# Stage 1: Build
FROM golang:1.27.2-bookworm AS builder

WORKDIR /app

# Download dependencies first
COPY go.mod go.sum ./
RUN go mod download

# Copy project source
COPY . .

# Build Linux executable
RUN CGO_ENABLED=0 GOOS=linux go build -o /raftkv ./cmd/raftkv


# Stage 2: Runtime
FROM alpine:3.22

WORKDIR /app

# Copy compiled binary
COPY --from=builder /raftkv /usr/local/bin/raftkv

# Raft gRPC ports
EXPOSE 7001 7002 7003

# Start RaftKV
ENTRYPOINT ["/usr/local/bin/raftkv"]
