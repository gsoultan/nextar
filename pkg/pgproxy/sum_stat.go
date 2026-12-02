// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"time"

	"github.com/gsoultan/nextar/pkg/gpool"
)

// sumStat is several pools' statistics read as one: every count added together.
// Each pool is read as the method is called, so two methods may see different
// moments, as two calls on one pool's Stat would.
type sumStat []gpool.Stat

var _ gpool.Stat = sumStat(nil)

func (s sumStat) TotalConnections() int32 { return sum32(s, gpool.Stat.TotalConnections) }
func (s sumStat) IdleConnections() int32  { return sum32(s, gpool.Stat.IdleConnections) }
func (s sumStat) ActiveConnections() int32 {
	return sum32(s, gpool.Stat.ActiveConnections)
}
func (s sumStat) MaxConnections() int32 { return sum32(s, gpool.Stat.MaxConnections) }
func (s sumStat) AcquireCount() int64   { return sum64(s, gpool.Stat.AcquireCount) }
func (s sumStat) EmptyAcquireCount() int64 {
	return sum64(s, gpool.Stat.EmptyAcquireCount)
}
func (s sumStat) CanceledAcquireCount() int64 {
	return sum64(s, gpool.Stat.CanceledAcquireCount)
}
func (s sumStat) WaitingAcquires() int32 { return sum32(s, gpool.Stat.WaitingAcquires) }

func (s sumStat) AcquireDuration() time.Duration {
	var total time.Duration
	for _, stat := range s {
		total += stat.AcquireDuration()
	}
	return total
}

func sum32(s sumStat, read func(gpool.Stat) int32) int32 {
	var total int32
	for _, stat := range s {
		total += read(stat)
	}
	return total
}

func sum64(s sumStat, read func(gpool.Stat) int64) int64 {
	var total int64
	for _, stat := range s {
		total += read(stat)
	}
	return total
}
