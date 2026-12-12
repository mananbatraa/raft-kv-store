// Command kvbench drives load against a running cluster and reports
// throughput and latency percentiles.
//
//	kvbench -endpoints http://localhost:8081,... -clients 16 -duration 10s -reads 0.5
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mananbatraa/raft-kv-store/client"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "kvbench:", err)
		os.Exit(1)
	}
}

type sample struct {
	read bool
	lat  time.Duration
	err  bool
}

func run() error {
	endpoints := flag.String("endpoints", "http://localhost:8081,http://localhost:8082,http://localhost:8083", "comma-separated node URLs")
	clients := flag.Int("clients", 16, "concurrent clients")
	duration := flag.Duration("duration", 10*time.Second, "test duration")
	reads := flag.Float64("reads", 0.5, "fraction of operations that are reads")
	keys := flag.Int("keys", 1000, "key space size")
	valueSize := flag.Int("value-size", 100, "bytes per value")
	consistency := flag.String("consistency", "index", "read consistency: index, lease, follower, follower-lease, log or stale")
	flag.Parse()

	eps := strings.Split(*endpoints, ",")
	value := strings.Repeat("x", *valueSize)
	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	results := make([][]sample, *clients)
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < *clients; i++ {
		c, err := client.New(eps)
		if err != nil {
			return err
		}
		wg.Add(1)
		go func(i int, c *client.Client) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(i))) //nolint:gosec // load generation
			for ctx.Err() == nil {
				key := fmt.Sprintf("key-%d", rng.Intn(*keys))
				isRead := rng.Float64() < *reads
				t0 := time.Now()
				var err error
				if isRead {
					_, _, err = c.Get(ctx, key, client.Consistency(*consistency))
				} else {
					err = c.Put(ctx, key, value)
				}
				if ctx.Err() != nil {
					return // don't count requests cut off by the end of the run
				}
				results[i] = append(results[i], sample{read: isRead, lat: time.Since(t0), err: err != nil})
			}
		}(i, c)
	}
	wg.Wait()
	elapsed := time.Since(start)

	var readLat, writeLat []time.Duration
	errors := 0
	for _, rs := range results {
		for _, s := range rs {
			switch {
			case s.err:
				errors++
			case s.read:
				readLat = append(readLat, s.lat)
			default:
				writeLat = append(writeLat, s.lat)
			}
		}
	}
	total := len(readLat) + len(writeLat)
	fmt.Printf("clients=%d duration=%s reads=%.0f%% consistency=%s value=%dB\n",
		*clients, elapsed.Round(time.Millisecond), *reads*100, *consistency, *valueSize)
	fmt.Printf("throughput: %.0f ops/s (%d ok, %d errors)\n", float64(total)/elapsed.Seconds(), total, errors)
	report("reads ", readLat)
	report("writes", writeLat)
	return nil
}

func report(name string, lat []time.Duration) {
	if len(lat) == 0 {
		return
	}
	slices.Sort(lat)
	p := func(q float64) time.Duration { return lat[int(q*float64(len(lat)-1))].Round(10 * time.Microsecond) }
	fmt.Printf("%s n=%-7d p50=%-9s p95=%-9s p99=%-9s max=%s\n", name, len(lat), p(0.50), p(0.95), p(0.99), lat[len(lat)-1].Round(10*time.Microsecond))
}
