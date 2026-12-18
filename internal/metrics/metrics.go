// Package metrics exposes a node's Raft and KV state in the Prometheus text
// format.
//
// Point-in-time state (term, indexes, role, apply lag) is read from the node
// at scrape time by a custom collector, so the Raft package needs no metrics
// dependency. Latencies are measured by thin decorators around the node's
// Storage (WAL appends: fsync time and group-commit batch size) and Transport
// (outgoing RPCs), and by HTTP middleware for the client API.
package metrics

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/mananbatraa/raft-kv-store/kv"
	"github.com/mananbatraa/raft-kv-store/raft"
)

const namespace = "raftkv"

// StatsSource is the subset of kv.Server the collector reads.
type StatsSource interface {
	Stats() kv.Stats
}

// Metrics owns a Prometheus registry for one node.
type Metrics struct {
	reg *prometheus.Registry

	walAppendSeconds   prometheus.Histogram
	walBatchEntries    prometheus.Histogram
	walSnapshotSeconds prometheus.Histogram
	walHardStateSecs   prometheus.Histogram
	rpcSeconds         *prometheus.HistogramVec
	httpSeconds        *prometheus.HistogramVec
	httpRequests       *prometheus.CounterVec
}

// New creates the metrics for one node. Call SetSource once the KV server
// exists; until then the state collector reports nothing.
func New() *Metrics {
	m := &Metrics{reg: prometheus.NewRegistry()}
	m.walAppendSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: namespace, Subsystem: "wal", Name: "append_duration_seconds",
		Help:    "Time to durably append one batch of log entries (write + fsync).",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16), // 100µs .. 3.3s
	})
	m.walBatchEntries = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: namespace, Subsystem: "wal", Name: "append_batch_entries",
		Help:    "Log entries per durable append; >1 means group commit is batching proposals.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 12), // 1 .. 2048
	})
	m.walSnapshotSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: namespace, Subsystem: "wal", Name: "snapshot_duration_seconds",
		Help:    "Time to save a snapshot and rewrite the log.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14),
	})
	m.walHardStateSecs = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: namespace, Subsystem: "wal", Name: "hard_state_duration_seconds",
		Help:    "Time to durably record term and vote.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
	})
	m.rpcSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace, Subsystem: "raft", Name: "rpc_duration_seconds",
		Help:    "Latency of outgoing Raft RPCs by type and outcome.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
	}, []string{"rpc", "outcome"})
	m.httpSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace, Subsystem: "http", Name: "request_duration_seconds",
		Help:    "Client API request latency by route.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 17),
	}, []string{"route"})
	m.httpRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace, Subsystem: "http", Name: "requests_total",
		Help: "Client API requests by route and status code.",
	}, []string{"route", "code"})

	m.reg.MustRegister(
		m.walAppendSeconds, m.walBatchEntries, m.walSnapshotSeconds, m.walHardStateSecs,
		m.rpcSeconds, m.httpSeconds, m.httpRequests,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

// Registry returns the underlying registry, for tests and extra collectors.
func (m *Metrics) Registry() *prometheus.Registry { return m.reg }

// SetSource registers the collector that reads node state at scrape time.
func (m *Metrics) SetSource(src StatsSource) {
	m.reg.MustRegister(&stateCollector{src: src})
}

// Handler serves the metrics in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{Registry: m.reg})
}

// ObserveRequest implements server.RequestObserver.
func (m *Metrics) ObserveRequest(route string, status int, d time.Duration) {
	m.httpSeconds.WithLabelValues(route).Observe(d.Seconds())
	m.httpRequests.WithLabelValues(route, strconv.Itoa(status)).Inc()
}

// --- storage decorator ---

// Storage wraps s so WAL appends, snapshots and hard-state writes are timed.
// It forwards everything else unchanged.
func (m *Metrics) Storage(s raft.Storage) raft.Storage {
	return &storage{Storage: s, m: m}
}

type storage struct {
	raft.Storage
	m *Metrics
}

func (s *storage) Append(entries []raft.Entry) error {
	start := time.Now()
	err := s.Storage.Append(entries)
	if err == nil {
		s.m.walAppendSeconds.Observe(time.Since(start).Seconds())
		s.m.walBatchEntries.Observe(float64(len(entries)))
	}
	return err
}

func (s *storage) SetHardState(hs raft.HardState) error {
	start := time.Now()
	err := s.Storage.SetHardState(hs)
	if err == nil {
		s.m.walHardStateSecs.Observe(time.Since(start).Seconds())
	}
	return err
}

func (s *storage) SaveSnapshot(snapshot []byte, hs raft.HardState, entries []raft.Entry) error {
	start := time.Now()
	err := s.Storage.SaveSnapshot(snapshot, hs, entries)
	if err == nil {
		s.m.walSnapshotSeconds.Observe(time.Since(start).Seconds())
	}
	return err
}

// --- transport decorator ---

// Transport wraps t so every outgoing RPC is timed. If t can learn peer
// addresses at runtime (raft.PeerAddressSetter), so can the wrapper.
func (m *Metrics) Transport(t raft.Transport) raft.Transport {
	inner := &transport{t: t, m: m}
	if setter, ok := t.(raft.PeerAddressSetter); ok {
		return &addrTransport{transport: inner, setter: setter}
	}
	return inner
}

type transport struct {
	t raft.Transport
	m *Metrics
}

func observeRPC[A, R any](m *Metrics, name string, call func(context.Context, string, *A) (*R, error),
	ctx context.Context, peer string, args *A) (*R, error) {
	start := time.Now()
	reply, err := call(ctx, peer, args)
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	m.rpcSeconds.WithLabelValues(name, outcome).Observe(time.Since(start).Seconds())
	return reply, err
}

func (t *transport) RequestVote(ctx context.Context, peer string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	name := "request_vote"
	if args.PreVote {
		name = "pre_vote"
	}
	return observeRPC(t.m, name, t.t.RequestVote, ctx, peer, args)
}

func (t *transport) AppendEntries(ctx context.Context, peer string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	name := "append_entries"
	if len(args.Entries) == 0 {
		name = "heartbeat"
	}
	return observeRPC(t.m, name, t.t.AppendEntries, ctx, peer, args)
}

func (t *transport) InstallSnapshot(ctx context.Context, peer string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return observeRPC(t.m, "install_snapshot", t.t.InstallSnapshot, ctx, peer, args)
}

func (t *transport) TimeoutNow(ctx context.Context, peer string, args *raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	return observeRPC(t.m, "timeout_now", t.t.TimeoutNow, ctx, peer, args)
}

func (t *transport) ReadIndex(ctx context.Context, peer string, args *raft.ReadIndexArgs) (*raft.ReadIndexReply, error) {
	return observeRPC(t.m, "read_index", t.t.ReadIndex, ctx, peer, args)
}

type addrTransport struct {
	*transport
	setter raft.PeerAddressSetter
}

func (t *addrTransport) SetPeerAddr(id, addr string) { t.setter.SetPeerAddr(id, addr) }

// --- scrape-time state ---

type stateCollector struct{ src StatsSource }

var (
	descTerm      = desc("raft", "term", "Current Raft term.")
	descCommit    = desc("raft", "commit_index", "Highest log index known to be committed.")
	descApplied   = desc("raft", "applied_index", "Highest log index applied to the state machine.")
	descApplyLag  = desc("raft", "apply_lag_entries", "Committed entries not yet applied (commit_index - applied_index).")
	descLastLog   = desc("raft", "last_log_index", "Index of the last entry in the log.")
	descStable    = desc("raft", "stable_index", "Highest log index known to be durable on this node.")
	descSnapIndex = desc("raft", "snapshot_index", "Index covered by the latest snapshot.")
	descLogLen    = desc("raft", "log_entries", "Entries held in the in-memory log (after compaction).")
	descMembers   = desc("raft", "members", "Voting members in the current configuration.")
	descLearners  = desc("raft", "learners", "Servers catching up before being added.")
	descIsLeader  = desc("raft", "is_leader", "1 if this node is the leader.")
	descRole      = prometheus.NewDesc(prometheus.BuildFQName(namespace, "raft", "role"),
		"1 for the role this node currently has.", []string{"role"}, nil)
	descCampaigns     = desc("raft", "campaigns_total", "Elections this node started since it booted.")
	descWon           = desc("raft", "elections_won_total", "Elections this node won since it booted.")
	descLeaseRead     = desc("raft", "lease_reads_total", "Lease reads served from the leader lease without a quorum round trip.")
	descLeaseFall     = desc("raft", "lease_read_fallbacks_total", "Lease reads that fell back to ReadIndex (no valid lease).")
	descFollowerReads = desc("raft", "follower_reads_total", "Linearizable reads this node served as a non-leader with a read index from the leader.")
	descReadForwards  = desc("raft", "read_index_forwards_total", "ReadIndex RPCs this node sent to the leader for follower reads (concurrent reads share one).")
	descReadIndexReqs = desc("raft", "read_index_requests_total", "ReadIndex RPCs this node answered as leader.")
	descKeys          = desc("kv", "keys", "Keys in the state machine.")
	descStateSize     = desc("kv", "raft_state_bytes", "Size of the persisted Raft log and hard state.")
	descSnapshots     = desc("kv", "snapshots_total", "Snapshots taken by this node since it booted.")
	descWatchers      = desc("kv", "watchers", "Open watch streams on this node.")
	descWatchEvents   = desc("kv", "watch_events_total", "Change events delivered to watchers since boot.")
	descWatchFloor    = desc("kv", "watch_history_floor", "Highest log index whose change events may be missing from this node's watch history.")
	roles             = []string{raft.Follower.String(), raft.PreCandidate.String(), raft.Candidate.String(), raft.Leader.String()}
)

func desc(subsystem, name, help string) *prometheus.Desc {
	return prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, name), help, nil, nil)
}

func (c *stateCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descTerm, descCommit, descApplied, descApplyLag, descLastLog,
		descStable, descSnapIndex, descLogLen, descMembers, descLearners, descIsLeader, descRole,
		descCampaigns, descWon, descLeaseRead, descLeaseFall, descFollowerReads, descReadForwards, descReadIndexReqs, descKeys, descStateSize, descSnapshots,
		descWatchers, descWatchEvents, descWatchFloor} {
		ch <- d
	}
}

func (c *stateCollector) Collect(ch chan<- prometheus.Metric) {
	st := c.src.Stats()
	r := st.Raft
	gauge := func(d *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v)
	}
	counter := func(d *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v)
	}
	gauge(descTerm, float64(r.Term))
	gauge(descCommit, float64(r.CommitIndex))
	gauge(descApplied, float64(st.Applied))
	lag := 0.0
	if r.CommitIndex > st.Applied {
		lag = float64(r.CommitIndex - st.Applied)
	}
	gauge(descApplyLag, lag)
	gauge(descLastLog, float64(r.LastLogIndex))
	gauge(descStable, float64(r.StableIndex))
	gauge(descSnapIndex, float64(r.SnapshotIndex))
	gauge(descLogLen, float64(r.LogEntries))
	gauge(descMembers, float64(len(r.Members)))
	gauge(descLearners, float64(len(r.Learners)))
	isLeader := 0.0
	if r.Role == raft.Leader.String() {
		isLeader = 1
	}
	gauge(descIsLeader, isLeader)
	for _, role := range roles {
		v := 0.0
		if r.Role == role {
			v = 1
		}
		ch <- prometheus.MustNewConstMetric(descRole, prometheus.GaugeValue, v, role)
	}
	counter(descCampaigns, float64(r.Campaigns))
	counter(descWon, float64(r.ElectionsWon))
	counter(descLeaseRead, float64(r.LeaseReads))
	counter(descLeaseFall, float64(r.LeaseFallbacks))
	counter(descFollowerReads, float64(r.FollowerReads))
	counter(descReadForwards, float64(r.ReadIndexForwards))
	counter(descReadIndexReqs, float64(r.ReadIndexRequests))
	gauge(descKeys, float64(st.Keys))
	gauge(descStateSize, float64(st.StateSize))
	counter(descSnapshots, float64(st.Snapshots))
	gauge(descWatchers, float64(st.Watchers))
	counter(descWatchEvents, float64(st.WatchEvents))
	gauge(descWatchFloor, float64(st.WatchFloor))
}
