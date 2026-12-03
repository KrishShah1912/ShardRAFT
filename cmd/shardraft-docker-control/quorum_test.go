package main

import "testing"

func availableReplicas(mask int) replicaAvailability {
	result := make(replicaAvailability)

	for node := 1; node <= 5; node++ {
		result[node] = make(map[int]bool)

		if mask&(1<<(node-1)) == 0 {
			continue
		}

		for _, group := range quorumGroups {
			for _, member := range group.replicas {
				if member == node {
					result[node][group.id] = true
				}
			}
		}
	}

	return result
}

func TestQuorumHealthyCluster(t *testing.T) {
	for node := 1; node <= 5; node++ {
		if err := validateQuorum(
			node, availableReplicas(31),
		); err != nil {
			t.Fatalf("node %d: %v", node, err)
		}
	}
}

func TestQuorumRejectSecondFailure(t *testing.T) {
	available := availableReplicas(31)
	delete(available, 1)

	if err := validateQuorum(2, available); err == nil {
		t.Fatal("expected quorum rejection")
	}
}

func TestQuorumRejectMissingObservations(t *testing.T) {
	if err := validateQuorum(1, nil); err == nil {
		t.Fatal("missing observations must reject action")
	}
}

func TestQuorumRejectMissingGroup(t *testing.T) {
	available := availableReplicas(31)
	delete(available[2], 1)

	if err := validateQuorum(1, available); err == nil {
		t.Fatal("missing shard replica must reject action")
	}
}

func TestQuorumRejectMissingMetadata(t *testing.T) {
	available := availableReplicas(31)
	delete(available[2], 5)

	if err := validateQuorum(1, available); err == nil {
		t.Fatal("missing metadata replica must reject action")
	}
}

func TestQuorumInvalidNode(t *testing.T) {
	for _, node := range []int{0, 6, -1} {
		if err := validateQuorum(
			node, availableReplicas(31),
		); err == nil {
			t.Fatalf("accepted invalid node %d", node)
		}
	}
}

func TestQuorumAllAvailabilityCombinations(t *testing.T) {
	placements := [][]int{
		{1, 2, 3},
		{2, 3, 4},
		{3, 4, 5},
		{1, 4, 5},
		{1, 2, 3},
	}

	checked := 0

	for mask := 0; mask < 32; mask++ {
		for target := 1; target <= 5; target++ {
			expected := true

			for _, replicas := range placements {
				remaining := 0

				for _, node := range replicas {
					if node != target &&
						mask&(1<<(node-1)) != 0 {
						remaining++
					}
				}

				if remaining < 2 {
					expected = false
				}
			}

			actual := validateQuorum(
				target,
				availableReplicas(mask),
			) == nil

			if actual != expected {
				t.Fatalf(
					"mask=%d target=%d expected=%v actual=%v",
					mask, target, expected, actual,
				)
			}

			checked++
		}
	}

	t.Logf("verified %d availability combinations", checked)
}
