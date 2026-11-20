//go:build tools

package tools

// Keeps Phase 7 dependencies in go.mod until the code importing them lands.
import (
	_ "google.golang.org/grpc"
)
