package compat

import (
	"path/filepath"
	"testing"
)

func TestRustSDKAgainstPebble(t *testing.T) {
	binary := prerequisite(t, "FLAMEDB_PEBBLE_BINARY")
	t.Setenv("FLAMEDB_RUST_TEST_ADDR", startServer(t, binary))
	runConsumer(t, filepath.Join("..", "..", "pkg", "rust"), "RUST_SDK_OK",
		"cargo", "test", "--locked", "--test", "server", "--", "--ignored", "--nocapture")
}
