package ha

import (
	"errors"
	"time"
)

// Config is how cautious the cluster is. Zero fields take the defaults.
type Config struct {
	// FailoverAfter is how long a majority must have failed to reach the
	// primary before a failover is decided. Shorter fails over faster;
	// longer rides out a network blip. Default 10s.
	FailoverAfter time.Duration
	// MaxLagBytes is how far behind the primary's last known position a
	// replica may be and still be promoted automatically. Default 16 MiB.
	MaxLagBytes uint64
	// ClockSkew is allowed between the lease holder's clock and the
	// decider's. Default 2s.
	ClockSkew time.Duration
	// FailbackLagBytes is how close the preferred member must have caught
	// up before it is switched back to. Default 0: fully caught up.
	FailbackLagBytes uint64
}

// DefaultFailoverAfter, DefaultMaxLagBytes and DefaultClockSkew are the
// defaults Config.WithDefaults fills in.
const (
	DefaultFailoverAfter = 10 * time.Second
	DefaultMaxLagBytes   = 16 << 20
	DefaultClockSkew     = 2 * time.Second
)

// WithDefaults returns c with every zero field set to its default.
func (c Config) WithDefaults() Config {
	if c.FailoverAfter == 0 {
		c.FailoverAfter = DefaultFailoverAfter
	}
	if c.MaxLagBytes == 0 {
		c.MaxLagBytes = DefaultMaxLagBytes
	}
	if c.ClockSkew == 0 {
		c.ClockSkew = DefaultClockSkew
	}
	return c
}

// Validate refuses settings that would make a decision unsafe.
func (c Config) Validate() error {
	if c.FailoverAfter < 0 || c.ClockSkew < 0 {
		return errors.New("ha: durations must not be negative")
	}
	return nil
}
