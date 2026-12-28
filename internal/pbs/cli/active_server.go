package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

func (c *Client) ActiveServer(ctx context.Context) (string, error) {
	return c.serverHost(ctx, false)
}

// FlatUIDServer accepts only explicit PBS confirmation for this submission.
func (c *Client) FlatUIDServer(ctx context.Context) (string, error) {
	return c.serverHost(ctx, true)
}

func (c *Client) serverHost(ctx context.Context, requireFlat bool) (string, error) {
	out, err := c.command(ctx, "qstat", "-Bf", "-F", "json")
	if err != nil {
		return "", err
	}

	return parseServerHost(out, requireFlat)
}

func parseServerHost(out []byte, requireFlat bool) (string, error) {
	var response struct {
		Server map[string]struct {
			Flat  json.RawMessage `json:"flatuid"`
			Host  string          `json:"server_host"`
			State string          `json:"server_state"`
		} `json:"Server"`
	}

	if err := json.Unmarshal(out, &response); err != nil {
		return "", fmt.Errorf("decode PBS server status: %w", err)
	}

	if len(response.Server) != 1 {
		return "", fmt.Errorf("expected exactly one PBS server")
	}

	for _, server := range response.Server {
		switch strings.ToLower(server.State) {
		case "active", "scheduling", "idle":
		default:
			return "", fmt.Errorf("PBS server unavailable: %s", server.State)
		}

		host := strings.ToLower(
			strings.TrimSuffix(strings.TrimSpace(server.Host), "."),
		)

		if host == "" {
			return "", fmt.Errorf("missing PBS server_host")
		}

		if requireFlat {
			var text string
			if string(server.Flat) != "true" && (json.Unmarshal(server.Flat, &text) != nil || !strings.EqualFold(text, "true")) {
				return "", fmt.Errorf("PBS flatuid not explicitly enabled")
			}
		}
		return host, nil
	}

	return "", fmt.Errorf("PBS server not found")
}
