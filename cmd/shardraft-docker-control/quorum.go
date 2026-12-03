package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"
)

var quorumGroups = []struct {
	name     string
	id       int
	replicas []int
}{
	{"Shard 1", 1, []int{1, 2, 3}},
	{"Shard 2", 2, []int{2, 3, 4}},
	{"Shard 3", 3, []int{3, 4, 5}},
	{"Shard 4", 4, []int{1, 4, 5}},
	{"Metadata", 5, []int{1, 2, 3}},
}

type replicaAvailability map[int]map[int]bool

func validateQuorum(
	target int,
	available replicaAvailability,
) error {
	if target < 1 || target > 5 {
		return fmt.Errorf("invalid storage node")
	}

	for _, group := range quorumGroups {
		remaining := 0

		for _, node := range group.replicas {
			if node != target && available[node][group.id] {
				remaining++
			}
		}

		required := len(group.replicas)/2 + 1

		if remaining < required {
			return fmt.Errorf(
				"quorum protection: %s would have %d/%d required reachable replicas",
				group.name,
				remaining,
				required,
			)
		}
	}

	return nil
}

func fetchStatus(
	ctx context.Context,
	client *http.Client,
	url string,
	result any,
) bool {
	req, err := http.NewRequestWithContext(
		ctx, http.MethodGet, url, nil,
	)
	if err != nil {
		return false
	}

	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return false
	}

	return json.NewDecoder(
		io.LimitReader(resp.Body, 1<<20),
	).Decode(result) == nil
}

func storageBaseURL(node int) string {
	if os.Getenv("SHARDRAFT_CONTROL_NETWORK") == "compose" {
		return fmt.Sprintf("http://n%d:8080", node)
	}

	return fmt.Sprintf("http://127.0.0.1:%d", 18080+node)
}

func observeReplicas(
	ctx context.Context,
) replicaAvailability {
	client := &http.Client{
		Timeout: 2500 * time.Millisecond,
		CheckRedirect: func(
			req *http.Request,
			via []*http.Request,
		) error {
			return http.ErrUseLastResponse
		},
	}

	result := make(replicaAvailability)
	var mu sync.Mutex
	var wg sync.WaitGroup

	for node := 1; node <= 5; node++ {
		wg.Add(1)

		go func(node int) {
			defer wg.Done()

			groups := make(map[int]bool)

			var status struct {
				ID     int    `json:"id"`
				Mode   string `json:"mode"`
				Groups []struct {
					ShardID int `json:"shard_id"`
				} `json:"groups"`
			}

			url := storageBaseURL(node) + "/status"

			if fetchStatus(ctx, client, url, &status) &&
				status.ID == node &&
				status.Mode == "multi-raft" {
				for _, group := range status.Groups {
					groups[group.ShardID] = true
				}
			}

			delete(groups, 5)

			if node <= 3 {
				var metadata struct {
					NodeID      int    `json:"node_id"`
					GroupID     int    `json:"group_id"`
					Role        string `json:"role"`
					Consistency string `json:"consistency"`
				}

				metadataURL := storageBaseURL(node) +
					"/api/v1/metadata/status"

				if fetchStatus(ctx, client, metadataURL, &metadata) &&
					metadata.NodeID == node &&
					metadata.GroupID == 5 &&
					metadata.Consistency == "local" &&
					(metadata.Role == "leader" ||
						metadata.Role == "follower" ||
						metadata.Role == "candidate") {
					groups[5] = true
				}
			}

			mu.Lock()
			result[node] = groups
			mu.Unlock()
		}(node)
	}

	wg.Wait()
	return result
}
