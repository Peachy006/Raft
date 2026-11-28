// A minimal implementation of the Raft consensus algorithm.
//
//	go run . 1                start node 1 (also 2 and 3, in other terminals)
//	go run . client "hello"   send a command to the cluster
package main

import (
	"log"
	"net"
	"os"
	"strconv"

	"google.golang.org/grpc"

	"raft/pb"
)

// The cluster is fixed: every node knows the address of every node.
var addresses = map[int64]string{
	1: "127.0.0.1:50051",
	2: "127.0.0.1:50052",
	3: "127.0.0.1:50053",
}

const usage = `usage: go run . <node id 1-3>  |  go run . client "<command>"`

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	if len(os.Args) == 3 && os.Args[1] == "client" {
		runClient(os.Args[2])
		return
	}
	if len(os.Args) != 2 {
		log.Fatal(usage)
	}
	id, err := strconv.ParseInt(os.Args[1], 10, 64)
	if err != nil || addresses[id] == "" {
		log.Fatal(usage)
	}

	listener, err := net.Listen("tcp", addresses[id])
	if err != nil {
		log.Fatal(err)
	}
	node := NewNode(id)
	server := grpc.NewServer()
	pb.RegisterRaftServer(server, node)

	go node.electionLoop()

	log.Printf("[node %d] listening on %s", id, addresses[id])
	log.Fatal(server.Serve(listener))
}
