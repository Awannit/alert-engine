// Package cmd holds the command-line entry points. It only wires parts
// together; the logic lives in app/.
package cmd

import (
	"github.com/spf13/cobra"
)

var root = &cobra.Command{
	Use:           "alert-engine",
	Short:         "Market alert engine for Twelve Data",
	SilenceUsage:  true,
	SilenceErrors: false,
}

// Execute runs the command line.
func Execute() error { return root.Execute() }
