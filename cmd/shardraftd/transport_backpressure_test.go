package main

import (
	"errors"
	"testing"

	"github.com/KrishShah1912/shardraft/internal/meta"
	"github.com/KrishShah1912/shardraft/internal/raft"
	"github.com/KrishShah1912/shardraft/internal/transport"
)

func TestMultiTransportBackpressureRecovery(t *testing.T) {
	peers := []transport.Peer{
		{ID: 1, Address: "127.0.0.1:19091"},
		{ID: 2, Address: "127.0.0.1:19092"},
		{ID: 4, Address: "127.0.0.1:19094"},
		{ID: 5, Address: "127.0.0.1:19095"},
	}

	sender, err := newMultiRaftTransport(
		3, meta.DefaultShardMap(), peers, 1,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	messages := make([]raft.Message, 128)
	for i := range messages {
		messages[i] = raft.Message{
			Type: raft.MsgHeartbeat,
			From: 3,
			To:   1,
			Term: 1,
		}
	}

	if err := sender.Send(1, messages); err != nil {
		t.Fatalf("backpressure became fatal: %v", err)
	}

	stats := sender.groups[1].Stats()

	if stats.Backpressure == 0 {
		t.Fatal("expected transport backpressure")
	}

	t.Logf("recoverable backpressure events: %d",
		stats.Backpressure)

	invalid := raft.Message{
		Type: raft.MsgHeartbeat,
		From: 3,
		To:   5,
		Term: 1,
	}

	if err := sender.Send(1, []raft.Message{invalid}); !errors.Is(err, transport.ErrPeer) {
		t.Fatalf("invalid peer error not preserved: %v", err)
	}

	if err := sender.Close(); err != nil {
		t.Fatal(err)
	}

	if err := sender.Send(1, messages); !errors.Is(err, transport.ErrClosed) {
		t.Fatalf("closed transport error not preserved: %v", err)
	}
}

func TestMetadataTransportBackpressureRecovery(t *testing.T) {
	sender, err := transport.NewGRPCTransport(
		uint64(meta.MetadataGroupID),
		[]transport.Peer{
			{ID: 2, Address: "127.0.0.1:19092"},
			{ID: 3, Address: "127.0.0.1:19093"},
		},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	messages := make([]raft.Message, 128)
	for i := range messages {
		messages[i] = raft.Message{
			Type: raft.MsgHeartbeat,
			From: 1,
			To:   2,
			Term: 1,
		}
	}

	if err := sendRaftMessages(sender, messages); err != nil {
		t.Fatalf("metadata backpressure became fatal: %v", err)
	}

	stats := sender.Stats()

	if stats.Backpressure == 0 {
		t.Fatal("expected metadata transport backpressure")
	}

	t.Logf("recoverable metadata backpressure events: %d",
		stats.Backpressure)

	invalid := raft.Message{
		Type: raft.MsgHeartbeat,
		From: 1,
		To:   99,
		Term: 1,
	}

	if err := sendRaftMessages(sender, []raft.Message{invalid}); !errors.Is(err, transport.ErrPeer) {
		t.Fatalf("invalid peer error not preserved: %v", err)
	}

	if err := sender.Close(); err != nil {
		t.Fatal(err)
	}

	if err := sendRaftMessages(sender, messages); !errors.Is(err, transport.ErrClosed) {
		t.Fatalf("closed transport error not preserved: %v", err)
	}
}
