//go:build tools

package tools

// Keeps Phase 7 dependencies in go.mod until the code importing them lands.
import (
	_ "github.com/google/uuid"
	_ "github.com/jackc/pgx/v5"
	_ "github.com/twmb/franz-go/pkg/kadm"
	_ "github.com/twmb/franz-go/pkg/kgo"
	_ "google.golang.org/grpc"
)
