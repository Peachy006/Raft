package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"

	"raft/pb"
)

// savedState is what Raft must remember after a crash. Without it a restarted
// node could vote twice in one term or forget committed entries.
type savedState struct {
	CurrentTerm int64
	VotedFor    int64
	Log         []*pb.LogEntry
}

func (n *Node) fileName() string {
	return fmt.Sprintf("data/node%d.json", n.id)
}

// save writes the persistent state to disk. It writes a temporary file and then
// renames it, so a crash cannot leave a half written file. A node that cannot
// save must stop. Must be called with n.mu locked.
func (n *Node) save() {
	data, err := json.Marshal(savedState{n.currentTerm, n.votedFor, n.log})
	if err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll("data", 0o755); err != nil {
		log.Fatal(err)
	}
	temp := n.fileName() + ".tmp"
	file, err := os.Create(temp)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := file.Write(data); err != nil {
		log.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		log.Fatal(err)
	}
	if err := file.Close(); err != nil {
		log.Fatal(err)
	}
	if err := os.Rename(temp, n.fileName()); err != nil {
		log.Fatal(err)
	}
}

// load restores the state saved by a previous run, if there is one.
func (n *Node) load() {
	data, err := os.ReadFile(n.fileName())
	if errors.Is(err, fs.ErrNotExist) {
		return // first start
	}
	if err != nil {
		log.Fatal(err)
	}
	var saved savedState
	if err := json.Unmarshal(data, &saved); err != nil {
		log.Fatal(err)
	}
	n.currentTerm, n.votedFor, n.log = saved.CurrentTerm, saved.VotedFor, saved.Log
}
