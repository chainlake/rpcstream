package config_test

import (
	"bytes"
	"encoding/csv"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/chainlake/rpcstream/internal/config"
)

func canonicalProfilesPath(t *testing.T) string {
	t.Helper()
	p, err := filepath.Abs("profiles/chain_profiles.yaml")
	if err != nil {
		t.Fatalf("abs profiles path: %v", err)
	}
	return p
}

func loadCanonicalDoc(t *testing.T) *config.ChainProfilesDocument {
	t.Helper()
	doc, err := config.LoadProfilesDocument(canonicalProfilesPath(t))
	if err != nil {
		t.Fatalf("load canonical profiles: %v", err)
	}
	return doc
}

func findChain(t *testing.T, doc *config.ChainProfilesDocument, uid string) *config.ChainProfileEntry {
	t.Helper()
	for i := range doc.Chains {
		if doc.Chains[i].ChainUID == uid {
			return &doc.Chains[i]
		}
	}
	t.Fatalf("chain %q not found", uid)
	return nil
}

func TestCanonicalProfilesV3SchemaAndBase(t *testing.T) {
	doc := loadCanonicalDoc(t)
	if doc.SchemaVersion != 3 || doc.ConfigVersion != 1 {
		t.Fatalf("versions = %d/%d", doc.SchemaVersion, doc.ConfigVersion)
	}
	if len(doc.Chains) != 13 {
		t.Fatalf("chains = %d, want 13", len(doc.Chains))
	}

	base := findChain(t, doc, "evm:8453")
	if base.Identity.ChainID == nil || *base.Identity.ChainID != "8453" {
		t.Fatalf("base chain_id = %v", base.Identity.ChainID)
	}
	if base.Identity.ChainName != "base" || base.Identity.ChainFullName != "Base Mainnet" ||
		base.Identity.Network != "mainnet" || base.Identity.Ecosystem != "ethereum" {
		t.Fatalf("base identity = %+v", base.Identity)
	}
	if base.Execution.VMFamily != "evm" || base.Execution.Architecture != "l2_rollup" ||
		base.Execution.RollupType == nil || *base.Execution.RollupType != "optimistic" ||
		base.Execution.SettlementChainUID == nil || *base.Execution.SettlementChainUID != "evm:1" {
		t.Fatalf("base execution = %+v", base.Execution)
	}
	if base.Data.PrimaryUnit != "block" || base.Data.UnitModel != "linear" || base.Data.CursorType != "integer" ||
		base.Data.Timing.TargetIntervalSeconds != 2.0 {
		t.Fatalf("base data = %+v", base.Data)
	}
	wantEntities := []string{"block", "transaction", "log", "receipt", "trace", "token_transfer"}
	if len(base.Data.Entities.Supported) != len(wantEntities) {
		t.Fatalf("base entities = %v", base.Data.Entities.Supported)
	}
	for i, want := range wantEntities {
		if base.Data.Entities.Supported[i] != want {
			t.Fatalf("base entities = %v, want %v", base.Data.Entities.Supported, wantEntities)
		}
	}
	if base.Consensus.Model != "optimistic_rollup" || base.Consensus.Finality.Model != "staged" ||
		base.Consensus.Finality.L1SettlementRequired == nil || !*base.Consensus.Finality.L1SettlementRequired {
		t.Fatalf("base consensus = %+v", base.Consensus)
	}
	if base.Capabilities.ReorgHandling == nil || !*base.Capabilities.ReorgHandling ||
		base.Capabilities.Parallelizable == nil || !*base.Capabilities.Parallelizable ||
		base.Capabilities.OrderingRequired == nil || !*base.Capabilities.OrderingRequired {
		t.Fatalf("base capabilities = %+v", base.Capabilities)
	}

	polygon := findChain(t, doc, "evm:137")
	if polygon.Execution.Architecture != "sidechain" || polygon.Execution.RollupType != nil || polygon.Execution.SettlementChainUID != nil {
		t.Fatalf("polygon execution = %+v", polygon.Execution)
	}
	avax := findChain(t, doc, "avax:cchain")
	if avax.Data.UnitModel != "linear" || avax.Execution.Architecture != "independent_l1" {
		t.Fatalf("avalanche profile = %+v/%+v", avax.Data, avax.Execution)
	}
	cosmos := findChain(t, doc, "cosmos:cosmoshub-4")
	if cosmos.Identity.ChainID == nil || *cosmos.Identity.ChainID != "cosmoshub-4" {
		t.Fatalf("cosmos chain_id = %v", cosmos.Identity.ChainID)
	}
	eth := findChain(t, doc, "evm:1")
	if eth.Identity.Ecosystem != "ethereum" || eth.Execution.Architecture != "l1" {
		t.Fatalf("eth = %+v / %+v", eth.Identity, eth.Execution)
	}
	btc := findChain(t, doc, "btc:mainnet")
	if btc.Identity.Ecosystem != "bitcoin" || btc.Identity.ChainID != nil {
		t.Fatalf("btc = %+v / %+v", btc.Identity, btc.Execution)
	}
	arb := findChain(t, doc, "evm:42161")
	for _, e := range arb.Data.Entities.Supported {
		if e == "l1_batch" {
			t.Fatalf("arbitrum must not claim unimplemented l1_batch")
		}
	}
	if sui := findChain(t, doc, "sui:mainnet"); len(sui.Data.Entities.Supported) != 0 {
		t.Fatalf("sui stub must not claim production entities: %v", sui.Data.Entities.Supported)
	}
}

func TestLoadChainProfilesV3RuntimeMapping(t *testing.T) {
	path := canonicalProfilesPath(t)
	profiles, err := config.LoadChainProfiles(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	cases := []struct {
		name, network, uid, chainType string
		interval                      float64
	}{
		{"ethereum", "mainnet", "evm:1", "evm", 12},
		{"bsc", "mainnet", "evm:56", "evm", 0.45},
		{"polygon", "mainnet", "evm:137", "evm", 2},
		{"arbitrum", "mainnet", "evm:42161", "evm", 0.25},
		{"base", "mainnet", "evm:8453", "evm", 2},
		{"solana", "mainnet", "sol:mainnet", "svm", 0.45},
		{"sui", "mainnet", "sui:mainnet", "move_vm", 1},
		{"aptos", "mainnet", "aptos:mainnet", "move_vm", 0.2},
		{"bitcoin", "mainnet", "btc:mainnet", "utxo", 600},
		{"cosmoshub", "mainnet", "cosmos:cosmoshub-4", "cosmos_vm", 6},
		{"near", "mainnet", "near:mainnet", "near_vm", 1.2},
		{"avalanche", "mainnet", "avax:cchain", "evm", 2},
	}
	for _, tc := range cases {
		p, ok := profiles[strings.ToLower(tc.name)+"\x00"+tc.network]
		if !ok {
			t.Fatalf("missing profile %s/%s", tc.name, tc.network)
		}
		if p.ChainUID != tc.uid || p.ChainType != tc.chainType || p.IntervalSeconds != tc.interval {
			t.Fatalf("%s/%s = %+v, want uid=%s type=%s interval=%v", tc.name, tc.network, p, tc.uid, tc.chainType, tc.interval)
		}
	}

	t.Setenv("CHAIN_PROFILES_PATH", path)
	p, err := config.GetChainProfile("base", "mainnet")
	if err != nil {
		t.Fatalf("GetChainProfile base: %v", err)
	}
	if p.ChainUID != "evm:8453" || p.ChainType != "evm" {
		t.Fatalf("GetChainProfile base = %+v", p)
	}
	if _, err := config.GetChainProfile("unknown", "mainnet"); err == nil {
		t.Fatalf("expected unknown profile error")
	}

	resolved, err := config.ResolveChainConfig(map[string]any{"name": "base", "network": "mainnet"}, path)
	if err != nil {
		t.Fatalf("ResolveChainConfig base: %v", err)
	}
	if resolved["uid"] != "evm:8453" || resolved["type"] != "evm" {
		t.Fatalf("resolved = %v", resolved)
	}
	if _, err := config.ResolveChainConfig(map[string]any{"name": "base", "network": "mainnet", "uid": "evm:1"}, path); err == nil {
		t.Fatalf("expected uid mismatch")
	}
	if _, err := config.ResolveChainConfig(map[string]any{"name": "base", "network": "mainnet", "type": "svm"}, path); err == nil {
		t.Fatalf("expected type mismatch")
	}
}

func TestProfilesV3ValidationRejectsInvalidDocuments(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(doc *config.ChainProfilesDocument)
	}{
		{"schema version", func(d *config.ChainProfilesDocument) { d.SchemaVersion = 2 }},
		{"config version", func(d *config.ChainProfilesDocument) { d.ConfigVersion = 0 }},
		{"empty chains", func(d *config.ChainProfilesDocument) { d.Chains = nil }},
		{"duplicate chain uid", func(d *config.ChainProfilesDocument) { d.Chains[1].ChainUID = d.Chains[0].ChainUID }},
		{"duplicate name network", func(d *config.ChainProfilesDocument) {
			d.Chains[1].Identity.ChainName = d.Chains[0].Identity.ChainName
			d.Chains[1].Identity.Network = d.Chains[0].Identity.Network
		}},
		{"missing chain name", func(d *config.ChainProfilesDocument) { d.Chains[0].Identity.ChainName = "" }},
		{"missing full name", func(d *config.ChainProfilesDocument) { d.Chains[0].Identity.ChainFullName = "" }},
		{"empty chain id", func(d *config.ChainProfilesDocument) { v := ""; d.Chains[0].Identity.ChainID = &v }},
		{"invalid vm family", func(d *config.ChainProfilesDocument) { d.Chains[0].Execution.VMFamily = "wasm" }},
		{"invalid architecture", func(d *config.ChainProfilesDocument) { d.Chains[0].Execution.Architecture = "sideways" }},
		{"invalid rollup type", func(d *config.ChainProfilesDocument) { v := "validium"; d.Chains[3].Execution.RollupType = &v }},
		{"l2 without rollup type", func(d *config.ChainProfilesDocument) { d.Chains[3].Execution.RollupType = nil }},
		{"l2 without settlement", func(d *config.ChainProfilesDocument) { d.Chains[3].Execution.SettlementChainUID = nil }},
		{"unresolved settlement", func(d *config.ChainProfilesDocument) {
			v := "evm:999999"
			d.Chains[3].Execution.SettlementChainUID = &v
		}},
		{"self settlement", func(d *config.ChainProfilesDocument) {
			v := d.Chains[3].ChainUID
			d.Chains[3].Execution.SettlementChainUID = &v
		}},
		{"non rollup with rollup type", func(d *config.ChainProfilesDocument) { v := "optimistic"; d.Chains[0].Execution.RollupType = &v }},
		{"non rollup with settlement", func(d *config.ChainProfilesDocument) { v := "evm:1"; d.Chains[0].Execution.SettlementChainUID = &v }},
		{"invalid consensus model", func(d *config.ChainProfilesDocument) { d.Chains[0].Consensus.Model = "magic" }},
		{"invalid finality model", func(d *config.ChainProfilesDocument) { d.Chains[0].Consensus.Finality.Model = "optimistic" }},
		{"missing l1 settlement bool", func(d *config.ChainProfilesDocument) { d.Chains[0].Consensus.Finality.L1SettlementRequired = nil }},
		{"negative depth", func(d *config.ChainProfilesDocument) {
			v := int64(-1)
			d.Chains[0].Consensus.Finality.SafeConfirmationDepth = &v
		}},
		{"invalid unit model", func(d *config.ChainProfilesDocument) { d.Chains[0].Data.UnitModel = "dag" }},
		{"invalid cursor type", func(d *config.ChainProfilesDocument) { d.Chains[0].Data.CursorType = "float" }},
		{"non positive interval", func(d *config.ChainProfilesDocument) { d.Chains[0].Data.Timing.TargetIntervalSeconds = 0 }},
		{"negative interval", func(d *config.ChainProfilesDocument) { d.Chains[0].Data.Timing.TargetIntervalSeconds = -1 }},
		{"nan interval", func(d *config.ChainProfilesDocument) { d.Chains[0].Data.Timing.TargetIntervalSeconds = math.NaN() }},
		{"duplicate entity", func(d *config.ChainProfilesDocument) {
			d.Chains[0].Data.Entities.Supported = append(d.Chains[0].Data.Entities.Supported, "block")
		}},
		{"empty entity", func(d *config.ChainProfilesDocument) {
			d.Chains[0].Data.Entities.Supported = append(d.Chains[0].Data.Entities.Supported, " ")
		}},
		{"unsupported evm entity", func(d *config.ChainProfilesDocument) {
			d.Chains[0].Data.Entities.Supported = append(d.Chains[0].Data.Entities.Supported, "l1_batch")
		}},
		{"unsupported non-evm entity", func(d *config.ChainProfilesDocument) {
			for i := range d.Chains {
				if d.Chains[i].ChainUID == "sol:mainnet" {
					d.Chains[i].Data.Entities.Supported = []string{"slot"}
				}
			}
		}},
		{"missing reorg handling", func(d *config.ChainProfilesDocument) { d.Chains[0].Capabilities.ReorgHandling = nil }},
		{"missing parallelizable", func(d *config.ChainProfilesDocument) { d.Chains[0].Capabilities.Parallelizable = nil }},
		{"missing ordering required", func(d *config.ChainProfilesDocument) { d.Chains[0].Capabilities.OrderingRequired = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			doc := loadCanonicalDoc(t)
			tc.mutate(doc)
			if err := config.ValidateProfilesDocument(doc); err == nil {
				t.Fatalf("expected validation error")
			}
		})
	}
}

func TestProfilesV3ParserRejectsLegacyAndMalformedYAML(t *testing.T) {
	validBytes, err := os.ReadFile(canonicalProfilesPath(t))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		content string
	}{
		{
			"legacy v2",
			"version: \"2.0\"\nchains:\n  - id: evm:1\n    meta:\n      chain_uid: evm:1\n      chain_name: ethereum\n      chain_type: evm\n      network: mainnet\n    data:\n      interval_seconds: 12\n",
		},
		{"missing schema version", strings.Replace(string(validBytes), "schema_version: 3\n", "", 1)},
		{"unknown field", strings.Replace(string(validBytes), "      network: mainnet\n", "      network: mainnet\n      enabled: true\n", 1)},
		{"multiple documents", string(validBytes) + "\n---\nschema_version: 3\nconfig_version: 1\nchains: []\n"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "profiles.yaml")
			if err := os.WriteFile(p, []byte(tc.content), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := config.LoadProfilesDocument(p); err == nil {
				t.Fatalf("expected parse/validation error")
			}
		})
	}
}

func readCSVRows(t *testing.T, path string) [][]string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
	if err != nil {
		t.Fatalf("parse csv %s: %v", path, err)
	}
	return rows
}

func TestProfilesCSVExportDeterministicAndContent(t *testing.T) {
	input := canonicalProfilesPath(t)
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	sum1, err := config.ExportChainProfilesCSV(input, dir1)
	if err != nil {
		t.Fatalf("export dir1: %v", err)
	}
	if _, err := config.ExportChainProfilesCSV(input, dir2); err != nil {
		t.Fatalf("export dir2: %v", err)
	}
	if sum1.ChainRows != 13 || sum1.EntityRows != 42 || len(sum1.Files) != 4 {
		t.Fatalf("summary = %+v", sum1)
	}
	wantFiles := []string{"dim_chains.csv", "dim_chain_entities.csv", "dim_chain_finality.csv", "dim_chain_capabilities.csv"}
	for _, name := range wantFiles {
		if _, err := os.Stat(filepath.Join(dir1, name)); err != nil {
			t.Fatalf("missing %s: %v", name, err)
		}
		b1, _ := os.ReadFile(filepath.Join(dir1, name))
		b2, _ := os.ReadFile(filepath.Join(dir2, name))
		if !bytes.Equal(b1, b2) {
			t.Fatalf("%s is not deterministic across exports", name)
		}
		if bytes.Contains(b1, []byte(",null,")) || bytes.HasSuffix(b1, []byte(",null")) {
			t.Fatalf("%s contains literal null field", name)
		}
	}

	chains := readCSVRows(t, filepath.Join(dir1, "dim_chains.csv"))
	if strings.Join(chains[0], ",") != "chain_uid,chain_id,chain_name,chain_full_name,network,ecosystem,vm_family,architecture,rollup_type,settlement_chain_uid,primary_unit,unit_model,cursor_type,target_interval_seconds,consensus_model,finality_model,l1_settlement_required" {
		t.Fatalf("dim_chains header = %v", chains[0])
	}
	if len(chains) != 14 {
		t.Fatalf("dim_chains rows = %d, want header+13", len(chains))
	}
	col := func(row []string, name string) string {
		idx := 0
		for i, h := range chains[0] {
			if h == name {
				idx = i
			}
		}
		return row[idx]
	}
	for _, row := range chains[1:] {
		switch col(row, "chain_uid") {
		case "evm:8453":
			if col(row, "chain_id") != "8453" || col(row, "chain_name") != "base" ||
				col(row, "architecture") != "l2_rollup" || col(row, "rollup_type") != "optimistic" ||
				col(row, "settlement_chain_uid") != "evm:1" || col(row, "l1_settlement_required") != "true" ||
				col(row, "target_interval_seconds") != "2" {
				t.Fatalf("base row = %v", row)
			}
		case "sol:mainnet":
			if col(row, "chain_id") != "" || col(row, "rollup_type") != "" || col(row, "settlement_chain_uid") != "" ||
				col(row, "l1_settlement_required") != "false" || col(row, "vm_family") != "svm" {
				t.Fatalf("solana row = %v", row)
			}
		case "evm:137":
			if col(row, "architecture") != "sidechain" || col(row, "rollup_type") != "" {
				t.Fatalf("polygon row = %v", row)
			}
		}
	}

	entities := readCSVRows(t, filepath.Join(dir1, "dim_chain_entities.csv"))
	if strings.Join(entities[0], ",") != "chain_uid,chain_name,entity_name,supported" {
		t.Fatalf("entities header = %v", entities[0])
	}
	if len(entities) != 43 {
		t.Fatalf("entity rows = %d, want 42", len(entities)-1)
	}
	for _, row := range entities[1:] {
		if row[3] != "true" {
			t.Fatalf("entity row supported != true: %v", row)
		}
		if row[0] == "sui:mainnet" {
			t.Fatalf("sui stub should not have supported entity rows: %v", row)
		}
	}

	finality := readCSVRows(t, filepath.Join(dir1, "dim_chain_finality.csv"))
	if strings.Join(finality[0], ",") != "chain_uid,chain_name,consensus_model,finality_model,safe_confirmation_depth,finalized_confirmation_depth,l1_settlement_required,settlement_chain_uid" {
		t.Fatalf("finality header = %v", finality[0])
	}
	for _, row := range finality[1:] {
		if row[0] == "evm:8453" {
			if row[3] != "staged" || row[4] != "" || row[5] != "" || row[6] != "true" || row[7] != "evm:1" {
				t.Fatalf("base finality row = %v", row)
			}
		}
	}

	caps := readCSVRows(t, filepath.Join(dir1, "dim_chain_capabilities.csv"))
	if strings.Join(caps[0], ",") != "chain_uid,chain_name,reorg_handling,parallelizable,ordering_required" {
		t.Fatalf("capabilities header = %v", caps[0])
	}
	if len(caps) != 14 {
		t.Fatalf("capabilities rows = %d", len(caps)-1)
	}

	// Re-exporting into the same directory is idempotent and preserves unrelated files.
	sentinel := filepath.Join(dir1, "README.txt")
	if err := os.WriteFile(sentinel, []byte("keep me"), 0o644); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(filepath.Join(dir1, "dim_chains.csv"))
	if _, err := config.ExportChainProfilesCSV(input, dir1); err != nil {
		t.Fatalf("re-export: %v", err)
	}
	after, _ := os.ReadFile(filepath.Join(dir1, "dim_chains.csv"))
	if !bytes.Equal(before, after) {
		t.Fatalf("re-export changed dim_chains.csv")
	}
	if got, _ := os.ReadFile(sentinel); string(got) != "keep me" {
		t.Fatalf("unrelated file was modified")
	}
}

func TestProfilesCSVExportEscapesFields(t *testing.T) {
	doc := loadCanonicalDoc(t)
	doc.Chains[0].Identity.ChainFullName = "Ethereum, \"Main\"\nLine"
	dir := t.TempDir()
	if _, err := config.ExportProfilesDocumentCSV(doc, dir); err != nil {
		t.Fatalf("export: %v", err)
	}
	rows := readCSVRows(t, filepath.Join(dir, "dim_chains.csv"))
	found := false
	for _, row := range rows[1:] {
		if row[0] == "evm:1" {
			found = true
			if row[3] != "Ethereum, \"Main\"\nLine" {
				t.Fatalf("escaped full name roundtrip = %q", row[3])
			}
		}
	}
	if !found {
		t.Fatalf("evm:1 row not found")
	}
}

func TestProfilesCSVExportFailureDoesNotPublishPartialOutputs(t *testing.T) {
	validInput := canonicalProfilesPath(t)
	// Invalid input must fail before creating output dir.
	bad := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(bad, []byte("schema_version: 2\nconfig_version: 1\nchains: []\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "out")
	if _, err := config.ExportChainProfilesCSV(bad, dir); err == nil {
		t.Fatalf("expected invalid config error")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("output dir should not be created on validation failure")
	}

	// Existing files must be untouched when validation fails.
	existing := t.TempDir()
	oldChains := filepath.Join(existing, "dim_chains.csv")
	if err := os.WriteFile(oldChains, []byte("old-chains\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := config.ExportChainProfilesCSV(bad, existing); err == nil {
		t.Fatalf("expected invalid config error")
	}
	if got, _ := os.ReadFile(oldChains); string(got) != "old-chains\n" {
		t.Fatalf("existing file changed on failed export: %q", got)
	}

	// A target directory must fail preflight before any rename happens.
	blocked := t.TempDir()
	oldFinal := filepath.Join(blocked, "dim_chains.csv")
	if err := os.WriteFile(oldFinal, []byte("old-chains\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(blocked, "dim_chain_capabilities.csv"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := config.ExportChainProfilesCSV(validInput, blocked); err == nil {
		t.Fatalf("expected target-directory error")
	}
	if got, _ := os.ReadFile(oldFinal); string(got) != "old-chains\n" {
		t.Fatalf("existing file changed after failed publication: %q", got)
	}
	entries, _ := os.ReadDir(blocked)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".rpcstream-csv-") {
			t.Fatalf("temp file left behind: %s", e.Name())
		}
	}

	// Output path that is a regular file must fail without modifying it.
	outFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(outFile, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := config.ExportChainProfilesCSV(validInput, outFile); err == nil {
		t.Fatalf("expected output-dir-is-file error")
	}
	if got, _ := os.ReadFile(outFile); string(got) != "keep" {
		t.Fatalf("output file modified")
	}
}
