package main

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/chainlake/rpcstream/internal/config"
)

func profilesCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "profiles",
		Short: "Chain profile metadata utilities",
	}
	var inputPath, outputDir string
	exportCmd := &cobra.Command{
		Use:   "export-csv",
		Short: "Export V3 chain profiles to normalized CSV files",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if outputDir == "" {
				return fmt.Errorf("--output-dir is required")
			}
			if inputPath == "" {
				inputPath = config.DefaultChainProfilesPath()
			}
			summary, err := config.ExportChainProfilesCSV(inputPath, outputDir)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "exported %d chains, %d entity rows to %s\n", summary.ChainRows, summary.EntityRows, summary.OutputDir)
			for _, f := range summary.Files {
				fmt.Fprintf(out, "  %s: %d rows (%s)\n", f.Name, f.Rows, f.Path)
			}
			return nil
		},
	}
	exportCmd.Flags().StringVar(&inputPath, "input", config.DefaultChainProfilesPath(), "path to V3 chain_profiles.yaml")
	exportCmd.Flags().StringVar(&outputDir, "output-dir", "", "directory for generated CSV files (required)")
	cmd.AddCommand(exportCmd)
	return cmd
}
