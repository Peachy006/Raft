package main

import (
	"context"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"raft/pb"
)

// runClient sends one command to the leader. It starts with node 1 and follows
// the leader hint, or tries the next node.
func runClient(command string) {
	if command == "" {
		log.Fatal("the command must not be empty")
	}
	target := int64(1)

	for attempt := 1; attempt <= 15; attempt++ {
		reply, err := submit(addresses[target], command)
		switch {
		case err == nil && reply.Success:
			log.Printf("OK: %q committed at index %d by leader node %d", command, reply.Index, target)
			return
		case err == nil && reply.LeaderId != 0 && reply.LeaderId != target:
			log.Printf("node %d is not the leader, redirected to node %d", target, reply.LeaderId)
			target = reply.LeaderId
			continue
		case err == nil:
			log.Printf("node %d knows no leader yet", target)
		case status.Code(err) == codes.Unavailable:
			log.Printf("node %d is unreachable", target)
		default:
			// For example a timeout: the command may or may not be committed
			// later, so sending it again could execute it twice.
			log.Fatalf("FAILED, outcome unknown: %v", err)
		}
		target = target%int64(len(addresses)) + 1
		time.Sleep(500 * time.Millisecond)
	}
	log.Fatal("FAILED: no leader found")
}

func submit(address, command string) (*pb.SubmitReply, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return pb.NewRaftClient(conn).Submit(ctx, &pb.SubmitRequest{Command: command})
}
