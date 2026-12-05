package flamedb

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

const topologyCommand = `CLUSTER {"type":"CLUSTER_TOPOLOGY"}`

// Execute sends one protocol query and returns its fields without rounding JSON integers.
// Use WriteBatch for multiline writes. The server enforces the API key's permissions.
func (c *Client) Execute(ctx context.Context, query string) (map[string]json.RawMessage, error) {
	if strings.ContainsAny(query, "\r\n\x00\x1f") {
		return nil, fmt.Errorf("flamedb: invalid command framing")
	}
	fields := strings.Fields(query)
	if len(fields) == 0 || strings.EqualFold(fields[0], "WRITE_BATCH") || strings.EqualFold(fields[0], "AUTH") {
		return nil, fmt.Errorf("flamedb: expected a single-line query")
	}
	return c.command(ctx, strings.TrimSpace(query))
}

type ClusterNode struct {
	ID      string `json:"id"`
	Address string `json:"addr"`
}

type ClusterTopology struct {
	Cluster           string        `json:"cluster"`
	Self              ClusterNode   `json:"self"`
	Nodes             []ClusterNode `json:"nodes"`
	ReplicationFactor int           `json:"replication_factor"`
	VirtualNodes      int           `json:"virtual_nodes"`
	ReadPolicy        string        `json:"read_policy"`
}

func (c *Client) Topology(ctx context.Context) (*ClusterTopology, error) {
	fields, err := c.Execute(ctx, topologyCommand)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	var result ClusterTopology
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, err
	}
	if result.Cluster != "ok" || result.Self.ID == "" || result.Nodes == nil {
		return nil, fmt.Errorf("flamedb: invalid cluster topology")
	}
	return &result, nil
}
