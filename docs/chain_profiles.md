# Chain Profiles (V3 Schema and CSV Metadata Export)

`internal/config/profiles/chain_profiles.yaml` is the **single source of truth**
for chain metadata. It is runtime configuration for RPCStream (chain identity,
VM family, timing, settlement relationship, and adapter-supported entities).

The CSV files under `exports/chain_metadata/` are **derived metadata artifacts**.
They are generated from the YAML by a Go-native exporter; RPCStream does not
depend on Python, Databricks APIs, dbt, or Strata to generate them.

## V3 Schema

Top-level fields:

```yaml
schema_version: 3
config_version: 1
chains:
  - chain_uid: evm:1
    identity: { ... }
    execution: { ... }
    data: { ... }
    consensus: { ... }
    capabilities: { ... }
```

Each chain entry contains:

- `chain_uid`: stable RPCStream identifier (for example `evm:1`, `evm:8453`,
  `sol:mainnet`, `cosmos:cosmoshub-4`). `identity.chain_uid` is also accepted
  for compatibility when `chain_uid` is omitted at the entry level; if both are
  set they must match. The legacy top-level `id` field is rejected.
- `identity`: `chain_id` (native protocol chain ID as a string or `null`),
  `chain_name`, `chain_full_name`, `network`, `ecosystem`.
- `execution`: `vm_family`, `architecture`, `rollup_type`,
  `settlement_chain_uid`.
  - `vm_family`: `evm`, `svm`, `move_vm`, `utxo`, `cosmos_vm`, `near_vm`.
  - `architecture`: `l1`, `l2_rollup`, `sidechain`, `independent_l1`,
    `appchain`, `unknown`.
  - `rollup_type`: `optimistic`, `zk`, or `null`. Must be set exactly for
    `l2_rollup` chains; non-rollup chains must use `null`.
  - `settlement_chain_uid`: existing chain UID for `l2_rollup` chains (not
    self), `null` otherwise.
- `data`: `primary_unit`, `unit_model` (`linear`, `sparse`, `hierarchical`),
  `cursor_type` (`integer`, `string`),
  `timing.target_interval_seconds` (positive finite nominal interval, not an
  observed performance metric), and `entities.supported`.
- `consensus`: `model` and `finality` (`model`: `probabilistic`,
  `deterministic`, `staged`, `unknown`; optional
  `safe_confirmation_depth`/`finalized_confirmation_depth` as non-negative
  integers or `null`; required `l1_settlement_required` boolean).
- `capabilities`: required booleans `reorg_handling`, `parallelizable`,
  `ordering_required`. These describe RPCStream processing capabilities, not
  chain consensus.

### Chain-specific classification notes

- Ethereum, BNB Chain: EVM L1.
- Polygon PoS: `sidechain` (not an Ethereum L2 rollup).
- Arbitrum One, OP Mainnet, Base Mainnet: EVM `l2_rollup` / `optimistic`,
  settled on `evm:1`; finality `staged` with `l1_settlement_required: true`.
- Avalanche C-Chain: EVM `independent_l1`, block cursor `linear`.
- Solana: `svm`; Sui/Aptos: `move_vm`; Bitcoin: `utxo`; Cosmos Hub:
  `cosmos_vm`; NEAR: `near_vm`.
- Cosmos Hub uses the canonical `chain_uid: cosmos:cosmoshub-4` and native
  `chain_id: "cosmoshub-4"`.
- `data.entities.supported` reflects **production adapter capabilities** in
  this repository. Only the EVM adapter has production fetchers/parsers and
  advertises `block`, `transaction`, `log`, `receipt`, `trace`,
  `token_transfer`. EVM `trace` additionally requires the configured RPC
  provider to support the trace/debug RPC methods (provider availability is an
  operational requirement, not a profile override). Sui currently has
  request-builder stubs only; Solana, Aptos, Bitcoin, Cosmos Hub, and NEAR have
  no adapter implementation, so their `supported` lists are empty. The
  unimplemented `l1_batch` entity was removed.
- Runtime collection selection is **not** stored in chain profiles. The
  entities actually ingested are configured by `entities` in `pipeline.yaml`.
- Confirmation depths are left `null` where a protocol does not define a
  single exact block/slot depth or where the guarantee depends on finality
  rules/tooling; the chosen finality model and L1 settlement flag capture the
  high-level semantics without inventing exact depths.

## V3 Loader and Validation

`internal/config/profiles.go` strictly decodes V3 YAML (unknown fields and
multiple YAML documents are rejected) and validates:

- `schema_version == 3`, `config_version == 1`, non-empty `chains`.
- Required identity, execution, data, consensus and capabilities fields.
- Enum values for VM family, architecture, rollup type, primary unit, unit
  model, cursor type, consensus model and finality model.
- Unique `chain_uid` and unique `chain_name + network`.
- `target_interval_seconds > 0` and finite.
- `rollup_type` / `settlement_chain_uid` consistency with architecture;
  settlement references resolve to another existing `chain_uid`.
- Required booleans (`l1_settlement_required`, all capabilities flags) must be
  present; omitted booleans are rejected rather than defaulting to `false`.
- Entity names are non-empty, unique within a chain, and consistent with the
  production adapter for the chain's `vm_family`.
- `null` optional values are represented as empty CSV fields (never the string
  `"null"`).

Runtime-facing `ChainProfile` fields are mapped as:

| Runtime field | V3 source |
|---|---|
| `ChainUID` | `chain_uid` |
| `ChainName` | `identity.chain_name` |
| `ChainType` | `execution.vm_family` |
| `Network` | `identity.network` |
| `IntervalSeconds` | `data.timing.target_interval_seconds` |

The active `RuntimeConfig.ChainUID` is also injected into every business entity row as the
non-null Parquet column `chain_uid` (see `docs/parquet_microbatch.md`). Downstream tables should
join on that row-level `chain_uid`; Hive directory partitions remain for organization/pruning and
are not the authoritative cross-chain identity.

Existing behavior is preserved for `DefaultChainProfilesPath()`,
`CHAIN_PROFILES_PATH`, `GetChainProfile()`, `ResolveChainConfig()`, duplicate
detection, caching, and chain UID/type mismatch validation.

Legacy V2 profile files are not silently accepted; V3 is the canonical format.

## CSV Metadata Exporter

Export command (Go CLI; no Python or Databricks dependency):

```bash
rpcstream profiles export-csv \
  --input internal/config/profiles/chain_profiles.yaml \
  --output-dir exports/chain_metadata
```

Run in this repository:

```bash
go run ./cmd/rpcstream profiles export-csv \
  --input internal/config/profiles/chain_profiles.yaml \
  --output-dir exports/chain_metadata
```

The exporter:

- validates the whole YAML before writing anything;
- rejects malformed/legacy V2 documents and invalid references;
- writes UTF-8 RFC 4180-compatible CSV using Go `encoding/csv` (correctly
  escaping commas, quotes and newlines);
- uses stable column order and deterministic rows (chains sorted by
  `chain_uid`; entities sorted by `entity_name`);
- creates the output directory when needed;
- writes temporary files and publishes only after all four outputs have been
  generated; failures do not partially publish a CSV set or overwrite
  unrelated files;
- is idempotent: exporting the same YAML twice produces byte-identical files;
- never modifies the source YAML.

### Generated files

`dim_chains.csv` — one row per chain:

```text
chain_uid,chain_id,chain_name,chain_full_name,network,ecosystem,vm_family,architecture,rollup_type,settlement_chain_uid,primary_unit,unit_model,cursor_type,target_interval_seconds,consensus_model,finality_model,l1_settlement_required
```

`dim_chain_entities.csv` — one row per adapter-supported chain/entity pair:

```text
chain_uid,chain_name,entity_name,supported
```

This file describes **adapter-supported** entities only. It intentionally has
no `enabled` field and does not represent the current runtime selection from
`pipeline.yaml`.

`dim_chain_finality.csv` — one row per chain:

```text
chain_uid,chain_name,consensus_model,finality_model,safe_confirmation_depth,finalized_confirmation_depth,l1_settlement_required,settlement_chain_uid
```

`safe_confirmation_depth` and `finalized_confirmation_depth` are empty when
`null`; `settlement_chain_uid` is populated from `execution.settlement_chain_uid`.

`dim_chain_capabilities.csv` — one row per chain:

```text
chain_uid,chain_name,reorg_handling,parallelizable,ordering_required
```

## Strata / dbt Seeds Integration

RPCStream remains independent of Strata and dbt. The typical downstream flow
is:

1. Generate CSVs from the canonical YAML.
2. Copy them into a Strata repository's `analytics/seeds/` directory (the path
   is a downstream choice; RPCStream never hardcodes it).
3. dbt Seeds load the CSV files into Databricks tables.

Example:

```bash
rpcstream profiles export-csv \
  --input internal/config/profiles/chain_profiles.yaml \
  --output-dir ../Strata/analytics/seeds
```

Generated files are committed or copied as derived artifacts; any change to
chain metadata must be made in `chain_profiles.yaml` first, then re-exported.

## Docker / Runtime Packaging

The production image copies `internal/config/profiles/chain_profiles.yaml` to
`/app/chain_profiles.yaml` and sets `CHAIN_PROFILES_PATH=/app/chain_profiles.yaml`.
`CHAIN_PROFILES_PATH` continues to override the default lookup path. The CSV
exporter is part of the same Go binary and does not require additional
runtime services.
