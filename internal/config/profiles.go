package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

// ChainProfile mirrors config/profiles/store.py.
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

type profilesFile struct {
	Chains []struct {
		Meta struct {
			ChainUID  string `yaml:"chain_uid"`
			ChainName string `yaml:"chain_name"`
			ChainType string `yaml:"chain_type"`
			Network   string `yaml:"network"`
		} `yaml:"meta"`
		Data struct {
			IntervalSeconds float64 `yaml:"interval_seconds"`
		} `yaml:"data"`
	} `yaml:"chains"`
}

// LoadChainProfiles mirrors load_chain_profiles with a small in-process cache.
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

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read chain profiles %s: %w", path, err)
	}
	var pf profilesFile
	if err := yaml.Unmarshal(data, &pf); err != nil {
		return nil, err
	}
	indexed := map[string]ChainProfile{}
	for _, e := range pf.Chains {
		if e.Meta.ChainUID == "" || e.Meta.ChainName == "" || e.Meta.ChainType == "" || e.Meta.Network == "" {
			return nil, fmt.Errorf("chain profile entries must define meta.chain_uid/name/type/network")
		}
		p := ChainProfile{
			ChainUID:        e.Meta.ChainUID,
			ChainName:       e.Meta.ChainName,
			ChainType:       e.Meta.ChainType,
			Network:         e.Meta.Network,
			IntervalSeconds: e.Data.IntervalSeconds,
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
