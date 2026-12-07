package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCommandValidatesEmptyTargets(t *testing.T) {
	t.Setenv("TERRARIUM_IDENTIFIER", "owner.example")
	t.Setenv("TERRARIUM_APP_PASSWORD", "secret")
	cmd := command()
	cmd.SetArgs(nil)
	if err := cmd.Execute(); err == nil {
		t.Fatal("expected error when no targets are configured")
	}
}

func TestCommandRejectsBadDurationEnv(t *testing.T) {
	t.Setenv("TERRARIUM_IDENTIFIER", "owner.example")
	t.Setenv("TERRARIUM_APP_PASSWORD", "secret")
	t.Setenv("TERRARIUM_RESCAN_INTERVAL", "not-a-duration")
	cmd := command()
	cmd.SetArgs([]string{"--pds=https://pds.example"})
	if err := cmd.Execute(); err == nil {
		t.Fatal("expected error for invalid TERRARIUM_RESCAN_INTERVAL")
	}
}

func TestCommandLoadsConfigFile(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "terrarium.json")
	if err := os.WriteFile(cfgPath, []byte(`{"unknown_field": 1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := command()
	cmd.SetArgs([]string{"--config=" + cfgPath})
	if err := cmd.Execute(); err == nil {
		t.Fatal("expected DisallowUnknownFields error for unknown config key")
	}
}
