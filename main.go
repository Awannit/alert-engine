// Command alert-engine runs the Twelve Data alert engine.
package main

import (
	"os"

	"github.com/Awannit/alert-engine/cmd"
)

func main() {
	if err := cmd.Execute(); err != nil {
		os.Exit(1)
	}
}
