// Package testenv gives live tests the Compose dev endpoints (same defaults as .env.example and the TS specs'
// `process.env[...] ?? default`), overridable by env. Unreachable infra still fails the test loudly.
package testenv

import "os"

func get(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func KafkaBrokers() string { return get("KAFKA_BROKERS", "localhost:19092") }
func PostgresURL() string {
	return get("POSTGRES_URL", "postgres://seatlock:seatlock@localhost:15432/seatlock")
}
