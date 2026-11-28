# Minimal Raft in Go with gRPC

A cluster of 3 nodes with fixed addresses (`main.go`): `127.0.0.1:50051-50053`.

## Run

Open four terminals in the project folder:

go run . 1                  # terminal 1
go run . 2                  # terminal 2
go run . 3                  # terminal 3
go run . client "set x 5"   # terminal 4

Then type a command to send it to the cluster, `stop 2` / `start 2` to crash and
restart a node, or `quit`.

### Or run each node by hand

Open three terminals in this folder, one per node:

```
go run . 1
go run . 2
go run . 3
```

In a fourth terminal, send commands:

```
go run . client "set x 5"
```

Every running node prints `APPLY ...` once it knows the command is committed.

Each node saves its state in `data/`. **Delete that folder to start from scratch.**

## Files

| File | Content |
|---|---|
| `raft.go` | The algorithm: election, replication, commit, client requests |
| `storage.go` | Saving and loading the persistent state |
| `main.go` | Node addresses and gRPC server |
| `client.go` | Command line client |
| `pb/raft.proto` | Messages and RPCs (the other files in `pb/` are generated) |