package config

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const (
	dimChainsFile            = "dim_chains.csv"
	dimChainEntitiesFile     = "dim_chain_entities.csv"
	dimChainFinalityFile     = "dim_chain_finality.csv"
	dimChainCapabilitiesFile = "dim_chain_capabilities.csv"
)

// ExportedProfileFile describes one generated CSV file.
type ExportedProfileFile struct {
	Name string
	Path string
	Rows int
}

// ProfilesExportSummary describes a completed CSV export.
type ProfilesExportSummary struct {
	OutputDir  string
	ChainRows  int
	EntityRows int
	Files      []ExportedProfileFile
}

type csvPayload struct {
	name string
	data []byte
	rows int
}

// ExportChainProfilesCSV loads and validates the V3 YAML at inputPath and
// publishes the four normalized CSV files into outputDir.
func ExportChainProfilesCSV(inputPath, outputDir string) (*ProfilesExportSummary, error) {
	doc, err := LoadProfilesDocument(inputPath)
	if err != nil {
		return nil, err
	}
	return ExportProfilesDocumentCSV(doc, outputDir)
}

// ExportProfilesDocumentCSV validates doc and atomically publishes the four
// normalized CSV files into outputDir. Existing unrelated files are never
// touched; the four known CSV outputs are replaced only after every output has
// been generated successfully.
func ExportProfilesDocumentCSV(doc *ChainProfilesDocument, outputDir string) (*ProfilesExportSummary, error) {
	if doc == nil {
		return nil, fmt.Errorf("chain profiles document is nil")
	}
	if err := ValidateProfilesDocument(doc); err != nil {
		return nil, fmt.Errorf("validate chain profiles: %w", err)
	}
	outputDir = strings.TrimSpace(outputDir)
	if outputDir == "" {
		return nil, fmt.Errorf("output directory is required")
	}
	payloads, chainRows, entityRows, err := buildProfileCSVPayloads(doc)
	if err != nil {
		return nil, err
	}
	if err := publishCSVPayloads(outputDir, payloads); err != nil {
		return nil, err
	}
	summary := &ProfilesExportSummary{
		OutputDir:  outputDir,
		ChainRows:  chainRows,
		EntityRows: entityRows,
		Files:      make([]ExportedProfileFile, 0, len(payloads)),
	}
	for _, p := range payloads {
		summary.Files = append(summary.Files, ExportedProfileFile{
			Name: p.name,
			Path: filepath.Join(outputDir, p.name),
			Rows: p.rows,
		})
	}
	return summary, nil
}

func buildProfileCSVPayloads(doc *ChainProfilesDocument) ([]csvPayload, int, int, error) {
	chains := append([]ChainProfileEntry(nil), doc.Chains...)
	sort.Slice(chains, func(i, j int) bool { return chains[i].ChainUID < chains[j].ChainUID })

	chainHeader := []string{
		"chain_uid", "chain_id", "chain_name", "chain_full_name", "network", "ecosystem",
		"vm_family", "architecture", "rollup_type", "settlement_chain_uid",
		"primary_unit", "unit_model", "cursor_type", "target_interval_seconds",
		"consensus_model", "finality_model", "l1_settlement_required",
	}
	chainRows := make([][]string, 0, len(chains))
	for _, c := range chains {
		chainRows = append(chainRows, []string{
			c.ChainUID,
			optionalString(c.Identity.ChainID),
			c.Identity.ChainName,
			c.Identity.ChainFullName,
			c.Identity.Network,
			c.Identity.Ecosystem,
			c.Execution.VMFamily,
			c.Execution.Architecture,
			optionalString(c.Execution.RollupType),
			optionalString(c.Execution.SettlementChainUID),
			c.Data.PrimaryUnit,
			c.Data.UnitModel,
			c.Data.CursorType,
			strconv.FormatFloat(c.Data.Timing.TargetIntervalSeconds, 'f', -1, 64),
			c.Consensus.Model,
			c.Consensus.Finality.Model,
			boolField(c.Consensus.Finality.L1SettlementRequired),
		})
	}

	entityHeader := []string{"chain_uid", "chain_name", "entity_name", "supported"}
	entityRows := make([][]string, 0)
	for _, c := range chains {
		entities := append([]string(nil), c.Data.Entities.Supported...)
		sort.Strings(entities)
		for _, ent := range entities {
			entityRows = append(entityRows, []string{c.ChainUID, c.Identity.ChainName, ent, "true"})
		}
	}

	finalityHeader := []string{
		"chain_uid", "chain_name", "consensus_model", "finality_model",
		"safe_confirmation_depth", "finalized_confirmation_depth",
		"l1_settlement_required", "settlement_chain_uid",
	}
	finalityRows := make([][]string, 0, len(chains))
	for _, c := range chains {
		finalityRows = append(finalityRows, []string{
			c.ChainUID,
			c.Identity.ChainName,
			c.Consensus.Model,
			c.Consensus.Finality.Model,
			optionalInt64(c.Consensus.Finality.SafeConfirmationDepth),
			optionalInt64(c.Consensus.Finality.FinalizedConfirmationDepth),
			boolField(c.Consensus.Finality.L1SettlementRequired),
			optionalString(c.Execution.SettlementChainUID),
		})
	}

	capabilityHeader := []string{"chain_uid", "chain_name", "reorg_handling", "parallelizable", "ordering_required"}
	capabilityRows := make([][]string, 0, len(chains))
	for _, c := range chains {
		capabilityRows = append(capabilityRows, []string{
			c.ChainUID,
			c.Identity.ChainName,
			boolField(c.Capabilities.ReorgHandling),
			boolField(c.Capabilities.Parallelizable),
			boolField(c.Capabilities.OrderingRequired),
		})
	}

	specs := []struct {
		name   string
		header []string
		rows   [][]string
	}{
		{dimChainsFile, chainHeader, chainRows},
		{dimChainEntitiesFile, entityHeader, entityRows},
		{dimChainFinalityFile, finalityHeader, finalityRows},
		{dimChainCapabilitiesFile, capabilityHeader, capabilityRows},
	}
	payloads := make([]csvPayload, 0, len(specs))
	for _, sp := range specs {
		data, err := encodeCSV(sp.header, sp.rows)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("encode %s: %w", sp.name, err)
		}
		payloads = append(payloads, csvPayload{name: sp.name, data: data, rows: len(sp.rows)})
	}
	return payloads, len(chainRows), len(entityRows), nil
}

func encodeCSV(header []string, rows [][]string) ([]byte, error) {
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	if err := w.Write(header); err != nil {
		return nil, err
	}
	for _, row := range rows {
		if err := w.Write(row); err != nil {
			return nil, err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func optionalString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func optionalInt64(p *int64) string {
	if p == nil {
		return ""
	}
	return strconv.FormatInt(*p, 10)
}

func boolField(p *bool) string {
	if p == nil {
		return ""
	}
	if *p {
		return "true"
	}
	return "false"
}

type csvBackup struct {
	path    string
	existed bool
	data    []byte
	mode    os.FileMode
}

func publishCSVPayloads(outputDir string, payloads []csvPayload) error {
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		return fmt.Errorf("create output directory %s: %w", outputDir, err)
	}

	// Preflight before creating any temporary files: a target directory would
	// make the final rename fail after earlier files were already published.
	finals := make([]string, len(payloads))
	for i, p := range payloads {
		final := filepath.Join(outputDir, p.name)
		finals[i] = final
		info, err := os.Lstat(final)
		if err == nil && info.IsDir() {
			return fmt.Errorf("output target %s is a directory", final)
		}
		if err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("stat output target %s: %w", final, err)
		}
	}

	type stagedFile struct {
		tmp   string
		final string
	}
	staged := make([]stagedFile, 0, len(payloads))
	cleanupTemps := func() {
		for _, s := range staged {
			_ = os.Remove(s.tmp)
		}
	}
	for i, p := range payloads {
		f, err := os.CreateTemp(outputDir, ".rpcstream-csv-*")
		if err != nil {
			cleanupTemps()
			return fmt.Errorf("create temp file for %s: %w", p.name, err)
		}
		tmp := f.Name()
		if err := f.Chmod(0o644); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			cleanupTemps()
			return fmt.Errorf("chmod temp file for %s: %w", p.name, err)
		}
		if _, err := f.Write(p.data); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			cleanupTemps()
			return fmt.Errorf("write temp file for %s: %w", p.name, err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			cleanupTemps()
			return fmt.Errorf("sync temp file for %s: %w", p.name, err)
		}
		if err := f.Close(); err != nil {
			_ = os.Remove(tmp)
			cleanupTemps()
			return fmt.Errorf("close temp file for %s: %w", p.name, err)
		}
		staged = append(staged, stagedFile{tmp: tmp, final: finals[i]})
	}

	backups := make([]csvBackup, len(staged))
	for i, s := range staged {
		b := csvBackup{path: s.final}
		info, err := os.Lstat(s.final)
		if err == nil {
			if info.IsDir() {
				cleanupTemps()
				return fmt.Errorf("output target %s is a directory", s.final)
			}
			old, err := os.ReadFile(s.final)
			if err != nil {
				cleanupTemps()
				return fmt.Errorf("read existing %s: %w", s.final, err)
			}
			b.existed = true
			b.data = old
			b.mode = info.Mode().Perm()
		} else if !os.IsNotExist(err) {
			cleanupTemps()
			return fmt.Errorf("stat output target %s: %w", s.final, err)
		}
		backups[i] = b
	}

	renamed := 0
	for i, s := range staged {
		if err := os.Rename(s.tmp, s.final); err != nil {
			// Roll back any earlier renames so the set is never half-published.
			for j := 0; j < renamed; j++ {
				b := backups[j]
				if b.existed {
					_ = os.WriteFile(b.path, b.data, b.mode)
				} else {
					_ = os.Remove(b.path)
				}
			}
			cleanupTemps()
			return fmt.Errorf("publish %s: %w", payloads[i].name, err)
		}
		renamed++
	}
	return nil
}
