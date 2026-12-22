package main

import (
	"testing"
	"time"
)

func TestParseBool(t *testing.T) {
	for in, want := range map[string]bool{
		"true": true, "1": true, "yes": true, "Y": true, "ON": true,
		"false": false, "0": false, "no": false, "n": false, "off": false,
	} {
		if got, err := parseBool(in); err != nil || got != want {
			t.Errorf("parseBool(%q) = %v, %v; want %v", in, got, err, want)
		}
	}

	for _, in := range []string{"", "2", "maybe"} {
		if _, err := parseBool(in); err == nil {
			t.Errorf("parseBool(%q): expected error", in)
		}
	}
}

func TestParseDuration(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"0":     0,
		"5":     5 * time.Second,
		"1.5":   1500 * time.Millisecond,
		"200ms": 200 * time.Millisecond,
		"2m":    2 * time.Minute,
		"1h30m": 90 * time.Minute,
	} {
		if got, err := parseDuration(in); err != nil || got != want {
			t.Errorf("parseDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
	}

	for _, in := range []string{"", "five", "5x", "NaN"} {
		if _, err := parseDuration(in); err == nil {
			t.Errorf("parseDuration(%q): expected error", in)
		}
	}
}
