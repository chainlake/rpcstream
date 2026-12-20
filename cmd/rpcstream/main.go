package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/logger"
)

var (
	cfgPath    string
	logLevel   string
	fromFlag   string
	toFlag     int64
	entityFlag string
)

func main() {
	if err := rootCmd().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err.Error())
		os.Exit(1)
	}
}

func rootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "rpcstream",
		Short: "RPC-native deterministic blockchain streaming engine (Go)",
		Long: `rpcstream ingests EVM chain data over RPC and delivers it to
Kafka / Parquet-on-S3 / Databricks Volumes with a contiguous
commit_watermark, gap-tolerant recovery and DLQ replay.

Python-compatible CLI: rpcstream --from checkpoint (resume),
rpcstream --from chainhead (ignore history), rpcstream --from N --to M (backfill).`,
		SilenceUsage: true,
		// Python-compatible: no subcommand = ingest (realtime or backfill).
		RunE: func(_ *cobra.Command, _ []string) error {
			return runIngestFromRoot()
		},
	}
	root.PersistentFlags().StringVar(&cfgPath, "config", "pipeline.yaml", "path to pipeline.yaml (PIPELINE_CONFIG env also honored)")
	root.PersistentFlags().StringVar(&logLevel, "log-level", "", "override logLevel (debug|info|warn|error)")
	root.Flags().StringVar(&fromFlag, "from", "", "start: checkpoint | chainhead | <cursor>")
	root.Flags().Int64Var(&toFlag, "to", 0, "inclusive end cursor (enables bounded backfill)")
	root.Flags().StringVar(&entityFlag, "entity", "", "comma-separated entity override")

	root.AddCommand(configValidateCmd())
	root.AddCommand(configPrintCmd())
	root.AddCommand(profilesCmd())
	root.AddCommand(planCmd())
	root.AddCommand(runCmd())
	root.AddCommand(runBackfillCmd())
	root.AddCommand(benchmarkCmd())
	root.AddCommand(versionCmd())
	return root
}

func loadCfg() (*config.PipelineConfig, *config.RuntimeConfig, *logger.Logger, error) {
	if p := os.Getenv("PIPELINE_CONFIG"); p != "" && cfgPath == "pipeline.yaml" {
		cfgPath = p
	}
	cfg, err := config.LoadPipelineConfig(cfgPath)
	if err != nil {
		return nil, nil, nil, err
	}
	if logLevel != "" {
		cfg.LogLevel = logLevel
	}
	rt, err := config.Resolve(cfg)
	if err != nil {
		return nil, nil, nil, err
	}
	log := logger.New("rpcstream", cfg.LogLevel)
	return cfg, rt, log, nil
}

func configValidateCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "config-validate",
		Short: "Validate pipeline.yaml (mirrors `rpcstream config validate`)",
		RunE: func(_ *cobra.Command, _ []string) error {
			_, rt, log, err := loadCfg()
			if err != nil {
				return err
			}
			log.Info("config.valid",
				"pipeline", rt.PipelineName,
				"mode", rt.PipelineMode,
				"chain", rt.NetworkLabel,
				"sink", rt.SinkType,
				"entities", rt.Entities,
			)
			fmt.Printf("OK pipeline=%s mode=%s chain=%s sink=%s\n", rt.PipelineName, rt.PipelineMode, rt.NetworkLabel, rt.SinkType)
			return nil
		},
	}
}

func configPrintCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "config-print",
		Short: "Print resolved runtime (topics, checkpoint, scheduler)",
		RunE: func(_ *cobra.Command, _ []string) error {
			_, rt, _, err := loadCfg()
			if err != nil {
				return err
			}
			fmt.Printf("pipeline: %s\nmode: %s\nchain: %s (%s)\n", rt.PipelineName, rt.PipelineMode, rt.NetworkLabel, rt.ChainUID)
			fmt.Printf("sink: %s\nentities: %v\ninternal: %v\n", rt.SinkType, rt.Entities, rt.Internal)
			fmt.Printf("checkpoint: %s\ncursor_state: %s\n", rt.Topics.Checkpoint, rt.Topics.WatermarkState)
			fmt.Printf("dlq: %s\n", rt.Topics.DLQ)
			fmt.Printf("topics:\n")
			for _, e := range rt.Entities {
				fmt.Printf("  %s -> %s\n", e, rt.Topics.Main[e])
			}
			fmt.Printf("erpc: %s\n", rt.Client.BaseURL)
			return nil
		},
	}
}

func planCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "plan",
		Short: "Show deterministic execution plan for from/to without running",
		RunE: func(_ *cobra.Command, _ []string) error {
			_, rt, _, err := loadCfg()
			if err != nil {
				return err
			}
			fmt.Printf("plan pipeline=%s mode=%s\n", rt.PipelineName, rt.PipelineMode)
			switch rt.PipelineMode {
			case "backfill":
				var from int64
				switch v := rt.StartCursor.(type) {
				case int64:
					from = v
				}
				fmt.Printf("range: %d..%d (%d cursors)\n", from, *rt.EndCursor, *rt.EndCursor-from+1)
			default:
				fmt.Printf("start: %v (follows chainhead via tracker)\n", rt.StartCursor)
			}
			return nil
		},
	}
}

func versionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print version",
		Run: func(_ *cobra.Command, _ []string) {
			fmt.Println("rpcstream-go batch-2 (rpc+scheduler+evm+runner+blackhole)")
		},
	}
}
