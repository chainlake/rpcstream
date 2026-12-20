package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProfilesExportCSVCmd(t *testing.T) {
	input, err := filepath.Abs("../../internal/config/profiles/chain_profiles.yaml")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	root := rootCmd()
	root.SetArgs([]string{"profiles", "export-csv", "--input", input, "--output-dir", dir})
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	if err := root.Execute(); err != nil {
		t.Fatalf("profiles export-csv: %v\n%s", err, out.String())
	}
	for _, name := range []string{"dim_chains.csv", "dim_chain_entities.csv", "dim_chain_finality.csv", "dim_chain_capabilities.csv"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("missing downloaded CSV %s: %v", name, err)
		}
	}
	text := out.String()
	if !strings.Contains(text, "exported 13 chains, 42 entity rows") ||
		!strings.Contains(text, "dim_chains.csv") ||
		!strings.Contains(text, "dim_chain_capabilities.csv") {
		t.Fatalf("unexpected summary output:\n%s", text)
	}
}

func TestProfilesExportCSVRequiresOutputDir(t *testing.T) {
	input, err := filepath.Abs("../../internal/config/profiles/chain_profiles.yaml")
	if err != nil {
		t.Fatal(err)
	}
	root := rootCmd()
	root.SetArgs([]string{"profiles", "export-csv", "--input", input})
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	if err := root.Execute(); err == nil {
		t.Fatalf("expected --output-dir error")
	}
}
