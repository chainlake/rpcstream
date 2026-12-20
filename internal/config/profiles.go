package config

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

const (
	// ChainProfileSchemaVersion is the canonical chain profile schema version.
	ChainProfileSchemaVersion = 3
	// ChainProfileConfigVersion is the config revision for the V3 profile file.
	ChainProfileConfigVersion = 1
)

// ChainProfilesDocument is the canonical V3 chain profile document.
type ChainProfilesDocument struct {
	SchemaVersion int                 `yaml:"schema_version"`
	ConfigVersion int                 `yaml:"config_version"`
	Chains        []ChainProfileEntry `yaml:"chains"`
}

// ChainProfileEntry is one chain definition in the V3 profile document.
type ChainProfileEntry struct {
	ChainUID     string            `yaml:"chain_uid"`
	Identity     ChainIdentity     `yaml:"identity"`
	Execution    ChainExecution    `yaml:"execution"`
	Data         ChainData         `yaml:"data"`
	Consensus    ChainConsensus    `yaml:"consensus"`
	Capabilities ChainCapabilities `yaml:"capabilities"`
}

// ChainIdentity describes the chain's stable identity and naming.
type ChainIdentity struct {
	// ChainUID is accepted inside identity for compatibility with callers that
	// place it there; the canonical location is the chain_uid field on the chain
	// entry. If both are supplied they must match.
	ChainUID      string  `yaml:"chain_uid"`
	ChainID       *string `yaml:"chain_id"`
	ChainName     string  `yaml:"chain_name"`
	ChainFullName string  `yaml:"chain_full_name"`
	Network       string  `yaml:"network"`
	Ecosystem     string  `yaml:"ecosystem"`
}

// ChainExecution separates VM family from network architecture.
type ChainExecution struct {
	VMFamily           string  `yaml:"vm_family"`
	Architecture       string  `yaml:"architecture"`
	RollupType         *string `yaml:"rollup_type"`
	SettlementChainUID *string `yaml:"settlement_chain_uid"`
}

// ChainData describes cursor traversal, timing and adapter-supported entities.
type ChainData struct {
	PrimaryUnit string        `yaml:"primary_unit"`
	UnitModel   string        `yaml:"unit_model"`
	CursorType  string        `yaml:"cursor_type"`
	Timing      ChainTiming   `yaml:"timing"`
	Entities    ChainEntities `yaml:"entities"`
}

// ChainTiming holds the nominal/reference target interval.
type ChainTiming struct {
	TargetIntervalSeconds float64 `yaml:"target_interval_seconds"`
}

// ChainEntities lists entities the chain adapter can produce. Runtime entity
// selection remains in pipeline.yaml.
type ChainEntities struct {
	Supported []string `yaml:"supported"`
}

// ChainConsensus separates the consensus mechanism from finality semantics.
type ChainConsensus struct {
	Model    string        `yaml:"model"`
	Finality ChainFinality `yaml:"finality"`
}

// ChainFinality describes finality semantics without conflating L2 confirmation
// with L1 settlement.
type ChainFinality struct {
	Model                      string `yaml:"model"`
	SafeConfirmationDepth      *int64 `yaml:"safe_confirmation_depth"`
	FinalizedConfirmationDepth *int64 `yaml:"finalized_confirmation_depth"`
	L1SettlementRequired       *bool  `yaml:"l1_settlement_required"`
}

// ChainCapabilities describes RPCStream processing capabilities.
type ChainCapabilities struct {
	ReorgHandling    *bool `yaml:"reorg_handling"`
	Parallelizable   *bool `yaml:"parallelizable"`
	OrderingRequired *bool `yaml:"ordering_required"`
}

// ChainProfile mirrors the runtime-facing subset of a chain profile.
type ChainProfile struct {
	ChainUID        string
	ChainName       string
	ChainType       string
	Network         string
	IntervalSeconds float64
}

var (
	profilesMu    sync.RWMutex
	profilesCache map[string]map[string]ChainProfile
)

var (
	validVMFamilies = map[string]bool{
		"evm": true, "svm": true, "move_vm": true, "utxo": true, "cosmos_vm": true, "near_vm": true,
	}
	validArchitectures = map[string]bool{
		"l1": true, "l2_rollup": true, "sidechain": true, "independent_l1": true, "appchain": true, "unknown": true,
	}
	validRollupTypes = map[string]bool{
		"optimistic": true, "zk": true,
	}
	validConsensusModels = map[string]bool{
		"proof_of_stake":            true,
		"delegated_proof_of_stake":  true,
		"proof_of_work":             true,
		"proof_of_authority":        true,
		"proof_of_staked_authority": true,
		"optimistic_rollup":         true,
		"tendermint_bft":            true,
		"unknown":                   true,
	}
	validFinalityModels = map[string]bool{
		"probabilistic": true, "deterministic": true, "staged": true, "unknown": true,
	}
	validUnitModels = map[string]bool{
		"linear": true, "sparse": true, "hierarchical": true,
	}
	validCursorTypes = map[string]bool{
		"integer": true, "string": true,
	}
	validPrimaryUnits = map[string]bool{
		"block": true, "slot": true, "checkpoint": true, "version": true,
	}
	evmSupportedEntities = map[string]bool{
		"block": true, "transaction": true, "log": true, "receipt": true, "trace": true, "token_transfer": true,
	}
)

// SupportedEntitiesForVMFamily returns the entity set the repository's
// production adapters can currently emit for a VM family. Only the EVM adapter
// has production fetchers/parsers; Sui is a request-builder stub and the other
// non-EVM families have no adapter implementation in this repository.
func SupportedEntitiesForVMFamily(vmFamily string) []string {
	if vmFamily != "evm" {
		return nil
	}
	return []string{"block", "transaction", "log", "receipt", "trace", "token_transfer"}
}

func profileKey(chain, network string) string {
	return strings.ToLower(strings.TrimSpace(chain)) + "\x00" + strings.ToLower(strings.TrimSpace(network))
}

// DefaultChainProfilesPath searches for chain_profiles.yaml next to the Go
// profiles package and falls back to the legacy Python location.
func DefaultChainProfilesPath() string {
	candidates := []string{
		"internal/config/profiles/chain_profiles.yaml",
		"rpcstream/config/profiles/chain_profiles.yaml",
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			abs, _ := filepath.Abs(c)
			return abs
		}
	}
	return candidates[0]
}

// LoadProfilesDocument reads, strictly decodes and validates a V3 chain
// profiles document. Unknown YAML fields and trailing documents are rejected.
func LoadProfilesDocument(path string) (*ChainProfilesDocument, error) {
	if path == "" {
		path = DefaultChainProfilesPath()
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read chain profiles %s: %w", path, err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var doc ChainProfilesDocument
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parse chain profiles %s: %w", path, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("parse chain profiles %s: multiple YAML documents are not supported", path)
		}
		return nil, fmt.Errorf("parse chain profiles %s: %w", path, err)
	}
	if err := ValidateProfilesDocument(&doc); err != nil {
		return nil, fmt.Errorf("validate chain profiles %s: %w", path, err)
	}
	return &doc, nil
}

// ValidateProfilesDocument enforces the V3 schema, enums, uniqueness and
// cross-chain reference rules. It normalizes trimmed strings in place.
func ValidateProfilesDocument(doc *ChainProfilesDocument) error {
	if doc == nil {
		return fmt.Errorf("chain profiles document is nil")
	}
	if doc.SchemaVersion != ChainProfileSchemaVersion {
		return fmt.Errorf("unsupported schema_version %d (must be %d)", doc.SchemaVersion, ChainProfileSchemaVersion)
	}
	if doc.ConfigVersion != ChainProfileConfigVersion {
		return fmt.Errorf("unsupported config_version %d (must be %d)", doc.ConfigVersion, ChainProfileConfigVersion)
	}
	if len(doc.Chains) == 0 {
		return fmt.Errorf("chains must not be empty")
	}

	uidSeen := map[string]bool{}
	nameNetSeen := map[string]bool{}

	for i := range doc.Chains {
		e := &doc.Chains[i]
		prefix := fmt.Sprintf("chains[%d]", i)

		topUID := strings.TrimSpace(e.ChainUID)
		identityUID := strings.TrimSpace(e.Identity.ChainUID)
		if topUID != "" && identityUID != "" && topUID != identityUID {
			return fmt.Errorf("%s: chain_uid %q conflicts with identity.chain_uid %q", prefix, topUID, identityUID)
		}
		uid := topUID
		if uid == "" {
			uid = identityUID
		}
		if uid == "" {
			return fmt.Errorf("%s: chain_uid is required", prefix)
		}
		e.ChainUID = uid
		e.Identity.ChainUID = identityUID

		if err := validateIdentity(prefix, &e.Identity); err != nil {
			return err
		}
		if err := validateExecution(prefix, &e.Execution); err != nil {
			return err
		}
		if err := validateData(prefix, &e.Data); err != nil {
			return err
		}
		if err := validateEntitySupport(prefix, e.Execution.VMFamily, e.Data.Entities.Supported); err != nil {
			return err
		}
		if err := validateConsensus(prefix, &e.Consensus); err != nil {
			return err
		}
		if err := validateCapabilities(prefix, &e.Capabilities); err != nil {
			return err
		}

		if uidSeen[uid] {
			return fmt.Errorf("%s: duplicate chain_uid %q", prefix, uid)
		}
		uidSeen[uid] = true

		k := profileKey(e.Identity.ChainName, e.Identity.Network)
		if nameNetSeen[k] {
			return fmt.Errorf("%s: duplicate chain_name/network %s/%s", prefix, e.Identity.ChainName, e.Identity.Network)
		}
		nameNetSeen[k] = true
	}

	// Second pass: validate settlement references now that every chain_uid is known.
	for i := range doc.Chains {
		e := &doc.Chains[i]
		prefix := fmt.Sprintf("chains[%d] (%s)", i, e.ChainUID)
		if e.Execution.Architecture == "l2_rollup" {
			if e.Execution.SettlementChainUID == nil || strings.TrimSpace(*e.Execution.SettlementChainUID) == "" {
				return fmt.Errorf("%s: l2_rollup requires settlement_chain_uid", prefix)
			}
			ref := strings.TrimSpace(*e.Execution.SettlementChainUID)
			e.Execution.SettlementChainUID = &ref
			if ref == e.ChainUID {
				return fmt.Errorf("%s: settlement_chain_uid must reference another chain, got self", prefix)
			}
			if !uidSeen[ref] {
				return fmt.Errorf("%s: settlement_chain_uid %q does not resolve to an existing chain", prefix, ref)
			}
		}
	}
	return nil
}

func validateIdentity(prefix string, id *ChainIdentity) error {
	if id.ChainID != nil {
		v := strings.TrimSpace(*id.ChainID)
		if v == "" {
			return fmt.Errorf("%s: identity.chain_id must be a non-empty string or null", prefix)
		}
		id.ChainID = &v
	}
	for name, ptr := range map[string]*string{
		"identity.chain_name":      &id.ChainName,
		"identity.chain_full_name": &id.ChainFullName,
		"identity.network":         &id.Network,
		"identity.ecosystem":       &id.Ecosystem,
	} {
		v := strings.TrimSpace(*ptr)
		if v == "" {
			return fmt.Errorf("%s: %s is required", prefix, name)
		}
		*ptr = v
	}
	return nil
}

func validateExecution(prefix string, ex *ChainExecution) error {
	ex.VMFamily = strings.TrimSpace(ex.VMFamily)
	ex.Architecture = strings.TrimSpace(ex.Architecture)
	if !validVMFamilies[ex.VMFamily] {
		return fmt.Errorf("%s: invalid execution.vm_family %q", prefix, ex.VMFamily)
	}
	if !validArchitectures[ex.Architecture] {
		return fmt.Errorf("%s: invalid execution.architecture %q", prefix, ex.Architecture)
	}
	if ex.RollupType != nil {
		v := strings.TrimSpace(*ex.RollupType)
		if v == "" {
			return fmt.Errorf("%s: execution.rollup_type must be a valid value or null", prefix)
		}
		if !validRollupTypes[v] {
			return fmt.Errorf("%s: invalid execution.rollup_type %q", prefix, v)
		}
		ex.RollupType = &v
	}
	if ex.SettlementChainUID != nil {
		v := strings.TrimSpace(*ex.SettlementChainUID)
		if v == "" {
			return fmt.Errorf("%s: execution.settlement_chain_uid must be a chain_uid or null", prefix)
		}
		ex.SettlementChainUID = &v
	}
	if ex.Architecture == "l2_rollup" {
		if ex.RollupType == nil {
			return fmt.Errorf("%s: l2_rollup requires execution.rollup_type", prefix)
		}
	} else {
		if ex.RollupType != nil {
			return fmt.Errorf("%s: execution.rollup_type must be null unless architecture is l2_rollup", prefix)
		}
		if ex.SettlementChainUID != nil {
			return fmt.Errorf("%s: execution.settlement_chain_uid must be null unless architecture is l2_rollup", prefix)
		}
	}
	return nil
}

func validateData(prefix string, data *ChainData) error {
	data.PrimaryUnit = strings.TrimSpace(data.PrimaryUnit)
	data.UnitModel = strings.TrimSpace(data.UnitModel)
	data.CursorType = strings.TrimSpace(data.CursorType)
	if !validPrimaryUnits[data.PrimaryUnit] {
		return fmt.Errorf("%s: invalid data.primary_unit %q", prefix, data.PrimaryUnit)
	}
	if !validUnitModels[data.UnitModel] {
		return fmt.Errorf("%s: invalid data.unit_model %q", prefix, data.UnitModel)
	}
	if !validCursorTypes[data.CursorType] {
		return fmt.Errorf("%s: invalid data.cursor_type %q", prefix, data.CursorType)
	}
	iv := data.Timing.TargetIntervalSeconds
	if math.IsNaN(iv) || math.IsInf(iv, 0) || iv <= 0 {
		return fmt.Errorf("%s: data.timing.target_interval_seconds must be a positive finite number", prefix)
	}
	seen := map[string]bool{}
	for j, raw := range data.Entities.Supported {
		ent := strings.TrimSpace(raw)
		if ent == "" {
			return fmt.Errorf("%s: data.entities.supported[%d] must not be empty", prefix, j)
		}
		if seen[ent] {
			return fmt.Errorf("%s: duplicate supported entity %q", prefix, ent)
		}
		seen[ent] = true
		data.Entities.Supported[j] = ent
	}
	return nil
}

func validateEntitySupport(prefix, vmFamily string, supported []string) error {
	if len(supported) == 0 {
		return nil
	}
	allowed := SupportedEntitiesForVMFamily(vmFamily)
	if len(allowed) == 0 {
		return fmt.Errorf("%s: vm_family %q has no production adapter entities, got %v", prefix, vmFamily, supported)
	}
	allowedSet := map[string]bool{}
	for _, e := range allowed {
		allowedSet[e] = true
	}
	for _, ent := range supported {
		if !allowedSet[ent] {
			return fmt.Errorf("%s: entity %q is not supported by the %s adapter", prefix, ent, vmFamily)
		}
	}
	return nil
}

func validateConsensus(prefix string, c *ChainConsensus) error {
	c.Model = strings.TrimSpace(c.Model)
	if !validConsensusModels[c.Model] {
		return fmt.Errorf("%s: invalid consensus.model %q", prefix, c.Model)
	}
	c.Finality.Model = strings.TrimSpace(c.Finality.Model)
	if !validFinalityModels[c.Finality.Model] {
		return fmt.Errorf("%s: invalid consensus.finality.model %q", prefix, c.Finality.Model)
	}
	if c.Finality.SafeConfirmationDepth != nil && *c.Finality.SafeConfirmationDepth < 0 {
		return fmt.Errorf("%s: consensus.finality.safe_confirmation_depth must be >= 0 or null", prefix)
	}
	if c.Finality.FinalizedConfirmationDepth != nil && *c.Finality.FinalizedConfirmationDepth < 0 {
		return fmt.Errorf("%s: consensus.finality.finalized_confirmation_depth must be >= 0 or null", prefix)
	}
	if c.Finality.L1SettlementRequired == nil {
		return fmt.Errorf("%s: consensus.finality.l1_settlement_required is required", prefix)
	}
	return nil
}

func validateCapabilities(prefix string, c *ChainCapabilities) error {
	if c.ReorgHandling == nil {
		return fmt.Errorf("%s: capabilities.reorg_handling is required", prefix)
	}
	if c.Parallelizable == nil {
		return fmt.Errorf("%s: capabilities.parallelizable is required", prefix)
	}
	if c.OrderingRequired == nil {
		return fmt.Errorf("%s: capabilities.ordering_required is required", prefix)
	}
	return nil
}

// LoadChainProfiles loads the V3 profile document and returns the runtime index
// keyed by chain_name/network. Results are cached per path.
func LoadChainProfiles(path string) (map[string]ChainProfile, error) {
	if path == "" {
		path = DefaultChainProfilesPath()
	}
	profilesMu.RLock()
	if m, ok := profilesCache[path]; ok {
		profilesMu.RUnlock()
		return m, nil
	}
	profilesMu.RUnlock()

	doc, err := LoadProfilesDocument(path)
	if err != nil {
		return nil, err
	}
	indexed := map[string]ChainProfile{}
	for _, e := range doc.Chains {
		p := ChainProfile{
			ChainUID:        e.ChainUID,
			ChainName:       e.Identity.ChainName,
			ChainType:       e.Execution.VMFamily,
			Network:         e.Identity.Network,
			IntervalSeconds: e.Data.Timing.TargetIntervalSeconds,
		}
		k := profileKey(p.ChainName, p.Network)
		if _, dup := indexed[k]; dup {
			return nil, fmt.Errorf("duplicate chain profile for %s/%s", p.ChainName, p.Network)
		}
		indexed[k] = p
	}
	profilesMu.Lock()
	if profilesCache == nil {
		profilesCache = map[string]map[string]ChainProfile{}
	}
	profilesCache[path] = indexed
	profilesMu.Unlock()
	return indexed, nil
}

// GetChainProfile mirrors get_chain_profile.
func GetChainProfile(chainName, network string) (ChainProfile, error) {
	path := os.Getenv("CHAIN_PROFILES_PATH")
	profiles, err := LoadChainProfiles(path)
	if err != nil {
		return ChainProfile{}, err
	}
	p, ok := profiles[profileKey(chainName, network)]
	if !ok {
		return ChainProfile{}, fmt.Errorf("unknown chain profile for name=%q, network=%q", chainName, network)
	}
	return p, nil
}

// ResolveChainConfig mirrors resolve_chain_config.
func ResolveChainConfig(chain map[string]any, profilesPath string) (map[string]any, error) {
	name, _ := chain["name"].(string)
	network, _ := chain["network"].(string)
	if strings.TrimSpace(name) == "" || strings.TrimSpace(network) == "" {
		return nil, fmt.Errorf("chain.name and chain.network are required")
	}
	var path string
	if profilesPath != "" {
		path = profilesPath
	} else {
		path = os.Getenv("CHAIN_PROFILES_PATH")
	}
	profiles, err := LoadChainProfiles(path)
	if err != nil {
		return nil, err
	}
	prof, ok := profiles[profileKey(name, network)]
	if !ok {
		return nil, fmt.Errorf("unknown chain profile for name=%q, network=%q", name, network)
	}
	out := map[string]any{}
	for k, v := range chain {
		out[k] = v
	}
	if uid, ok := out["uid"].(string); ok && strings.TrimSpace(uid) != "" && uid != prof.ChainUID {
		return nil, fmt.Errorf("chain.uid does not match profile for %s/%s: %q != %q", name, network, uid, prof.ChainUID)
	}
	if typ, ok := out["type"].(string); ok && strings.TrimSpace(typ) != "" && typ != prof.ChainType {
		return nil, fmt.Errorf("chain.type does not match profile for %s/%s: %q != %q", name, network, typ, prof.ChainType)
	}
	out["uid"] = prof.ChainUID
	out["type"] = prof.ChainType
	return out, nil
}
