package main

import "testing"

func TestComposeProjectDefault(t *testing.T) {
	t.Setenv("COMPOSE_PROJECT_NAME", "")

	if got := composeProject(); got != "shardraft" {
		t.Fatalf("expected shardraft, got %q", got)
	}
}

func TestComposeProjectOverride(t *testing.T) {
	t.Setenv("COMPOSE_PROJECT_NAME", "shardraft-freshcheck")

	if got := composeProject(); got != "shardraft-freshcheck" {
		t.Fatalf("unexpected project: %q", got)
	}
}
