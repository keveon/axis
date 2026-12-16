package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestVersionHasValue(t *testing.T) {
	if version == "" {
		t.Fatal("version must not be empty")
	}
}

func TestResolveOutboxDSN(t *testing.T) {
	t.Run("reads file and trims whitespace", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "dsn")
		if err := os.WriteFile(path, []byte("  postgres://user:secret@host/db  \n"), 0o600); err != nil {
			t.Fatalf("write DSN file: %v", err)
		}
		dsn, err := resolveOutboxDSN(path, "")
		if err != nil {
			t.Fatalf("resolve: %v", err)
		}
		if dsn != "postgres://user:secret@host/db" {
			t.Fatalf("DSN = %q", dsn)
		}
	})

	t.Run("uses fallback when file is not configured", func(t *testing.T) {
		dsn, err := resolveOutboxDSN("", "postgres://user:secret@host/db")
		if err != nil {
			t.Fatalf("resolve: %v", err)
		}
		if dsn != "postgres://user:secret@host/db" {
			t.Fatalf("DSN = %q", dsn)
		}
	})

	t.Run("rejects missing configuration", func(t *testing.T) {
		if _, err := resolveOutboxDSN("", ""); err == nil {
			t.Fatal("missing DSN unexpectedly accepted")
		}
	})

	t.Run("rejects conflicting configuration", func(t *testing.T) {
		if _, err := resolveOutboxDSN("/tmp/dsn", "postgres://user:secret@host/db"); err == nil {
			t.Fatal("conflicting DSN configuration unexpectedly accepted")
		}
	})

	t.Run("rejects empty file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "dsn")
		if err := os.WriteFile(path, []byte("   \n"), 0o600); err != nil {
			t.Fatalf("write DSN file: %v", err)
		}
		if _, err := resolveOutboxDSN(path, ""); err == nil {
			t.Fatal("empty DSN file unexpectedly accepted")
		}
	})
}
