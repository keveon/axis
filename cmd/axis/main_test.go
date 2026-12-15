package main

import "testing"

func TestVersionHasValue(t *testing.T) {
	if version == "" {
		t.Fatal("version must not be empty")
	}
}
