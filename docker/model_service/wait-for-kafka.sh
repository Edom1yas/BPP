#!/bin/bash
set -e

host="$1"
port="$2"
shift 2
cmd="$@"

echo "Waiting for Kafka at $host:$port..."

# Install netcat if not available
if ! command -v nc &> /dev/null; then
    apt-get update && apt-get install -y netcat-openbsd
fi

until nc -z "$host" "$port"; do
  echo "Kafka is unavailable - sleeping"
  sleep 2
done

echo "Kafka is ready - starting model service"
exec $cmd