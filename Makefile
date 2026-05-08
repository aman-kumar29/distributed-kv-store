.PHONY: build clean run stop client

# Build all binaries
build:
	go build -o bin/kvraft ./kv_store/
	go build -o bin/raft ./cmd/raft/
	go build -o bin/client ./client/

# Remove binaries and persistence data
clean:
	rm -rf bin/ raft-data/

# Start a 3-node cluster (backgrounded, logs to files)
run: build
	mkdir -p logs
	./bin/kvraft -port 8000 -kvport 9000 -peers "8001,8002" > logs/node-8000.log 2>&1 &
	./bin/kvraft -port 8001 -kvport 9001 -peers "8000,8002" > logs/node-8001.log 2>&1 &
	./bin/kvraft -port 8002 -kvport 9002 -peers "8000,8001" > logs/node-8002.log 2>&1 &
	@echo "Cluster started on ports 8000, 8001, 8002"
	@echo "KV ports: 9000, 9001, 9002"
	@echo "Logs: logs/node-*.log"

# Stop all running nodes
stop:
	-pkill -f "bin/kvraft" || true
	@echo "Cluster stopped"

# Client shortcut: make client cmd="SET x 42"
client: build
	./bin/client -nodes "8000:9000,8001:9001,8002:9002" -cmd "$(cmd)"