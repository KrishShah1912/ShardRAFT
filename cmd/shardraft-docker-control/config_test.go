package main

import "testing"

func TestControllerAddressDefault(t *testing.T) {
	t.Setenv("SHARDRAFT_CONTROL_ADDR", "")

	if got := controllerAddress(); got != "127.0.0.1:18090" {
		t.Fatalf("unexpected address: %q", got)
	}
}

func TestControllerAddressOverride(t *testing.T) {
	t.Setenv("SHARDRAFT_CONTROL_ADDR", "127.0.0.1:18095")

	if got := controllerAddress(); got != "127.0.0.1:18095" {
		t.Fatalf("unexpected address: %q", got)
	}
}

func TestStorageBaseURLHost(t *testing.T) {
	t.Setenv("SHARDRAFT_CONTROL_NETWORK", "")

	if got := storageBaseURL(3); got != "http://127.0.0.1:18083" {
		t.Fatalf("unexpected URL: %q", got)
	}
}

func TestStorageBaseURLCompose(t *testing.T) {
	t.Setenv("SHARDRAFT_CONTROL_NETWORK", "compose")

	if got := storageBaseURL(3); got != "http://n3:8080" {
		t.Fatalf("unexpected URL: %q", got)
	}
}
