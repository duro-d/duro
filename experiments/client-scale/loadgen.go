// Command loadgen measures unit spends against a loopback Duro gateway.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/bits"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type config struct {
	url, prefix, profile, mode, out   string
	startFile                         string
	period, duration, timeout, maxLag time.Duration
	clients, objects, cap             int
	shards, shardIndex                int
	startAtNS                         int64
	seed                              uint64
	traceRequests                     bool
}

func parse() (config, error) {
	var c config
	flag.StringVar(&c.url, "url", "", "gateway origin with a numeric loopback address")
	flag.StringVar(&c.profile, "profile", "spread", "hot or spread")
	flag.StringVar(&c.mode, "mode", "closed", "closed, open, null (scheduler only), or echo (loopback HTTP calibration)")
	flag.StringVar(&c.out, "out", ".", "output directory")
	flag.StringVar(&c.prefix, "prefix", strconv.FormatInt(time.Now().UnixNano(), 36), "unique request ID prefix for this run")
	flag.DurationVar(&c.duration, "duration", 10*time.Second, "request admission window")
	flag.DurationVar(&c.period, "period", 10*time.Second, "interval between opportunities for each open-loop client")
	flag.DurationVar(&c.timeout, "timeout", 5*time.Second, "HTTP client deadline")
	flag.DurationVar(&c.maxLag, "max-lag", 2*time.Millisecond, "drop open-loop slots older than this before sending")
	flag.IntVar(&c.clients, "clients", 1, "logical clients")
	flag.IntVar(&c.objects, "objects", 1, "number of initialized quota objects q0, q1, ...")
	flag.IntVar(&c.cap, "cap", 1024, "maximum simultaneous attempts")
	flag.Uint64Var(&c.seed, "seed", 1, "seed for spread placement")
	flag.IntVar(&c.shards, "shards", 1, "number of cooperating client processes")
	flag.IntVar(&c.shardIndex, "shard-index", 0, "zero-based client process index")
	flag.Int64Var(&c.startAtNS, "start-at-unix-ns", 0, "shared admission start in Unix nanoseconds (default now)")
	flag.StringVar(&c.startFile, "start-file", "", "wait for the launcher to publish a Unix nanosecond start time")
	flag.BoolVar(&c.traceRequests, "trace-requests", false, "save a client attempt journal after draining")
	flag.Parse()
	if c.startFile != "" && c.startAtNS != 0 {
		return c, errors.New("choose start-file or start-at-unix-ns")
	}
	if c.shards < 1 || c.shards > c.clients || c.shardIndex < 0 || c.shardIndex >= c.shards {
		return c, errors.New("shard count must be 1..clients and index 0..shards-1")
	}
	if c.mode != "null" && c.mode != "open" && c.mode != "closed" && c.mode != "echo" {
		return c, fmt.Errorf("unknown mode %q", c.mode)
	}
	if c.profile != "hot" && c.profile != "spread" {
		return c, fmt.Errorf("unknown profile %q", c.profile)
	}
	if c.clients < 1 || c.objects < 1 || c.objects > 1_000_000 ||
		c.cap < 1 || c.cap > 32_768 || c.mode == "closed" && c.localClients() > c.cap {
		return c, errors.New("clients must be positive, objects 1..1000000, cap 1..32768, and local closed clients <= cap")
	}
	if c.duration <= 0 || c.duration > time.Hour || c.period < time.Millisecond || c.period > time.Hour ||
		c.timeout <= 0 || c.timeout > time.Minute || c.maxLag <= 0 {
		return c, errors.New("duration must be in (0,1h], period in [1ms,1h], timeout in (0,1m], and max-lag positive")
	}
	if (&run{c: c}).globalBefore(c.duration) == math.MaxInt64 {
		return c, errors.New("planned slot count exceeds int64")
	}
	if c.mode == "open" || c.mode == "closed" {
		u, err := url.Parse(c.url)
		if err != nil || u.Scheme != "http" || u.User != nil || !net.ParseIP(u.Hostname()).IsLoopback() ||
			(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
			return c, errors.New("url must be an HTTP origin with a numeric loopback address")
		}
		c.url = "http://" + u.Host
		if os.Getenv("DURO_TOKEN") == "" || c.prefix == "" {
			return c, errors.New("set DURO_TOKEN and supply a nonempty prefix")
		}
	}
	return c, nil
}

// Durations below 32 ns are exact. Larger bins have width <= 1/16 of their lower bound.
type histogram [1024]int64

func (h *histogram) record(d time.Duration) {
	n := uint64(d)
	if n < 16 {
		h[n]++
		return
	}
	shift := bits.Len64(n) - 5
	h[shift*16+int(n>>shift)]++
}

func upper(i int) int64 {
	if i < 16 {
		return int64(i)
	}
	shift := i/16 - 1
	return (int64(i%16+17) << shift) - 1
}

func (h *histogram) export(m map[string]any, prefix string) {
	var count int64
	bins := make(map[int64]int64)
	for i, n := range h {
		if n > 0 {
			count += n
			bins[upper(i)] = n
		}
	}
	m[prefix+"histogram_ns"] = bins
	m[prefix+"sample_count"] = count
	for _, p := range []int64{50, 95, 99} {
		var accumulated int64
		var ns int64
		for i, n := range h {
			accumulated += n
			if accumulated >= (count*p+99)/100 {
				ns = upper(i)
				break
			}
		}
		m[fmt.Sprintf("%sp%d_ms", prefix, p)] = float64(ns) / 1e6
	}
}

type second struct {
	Second    int   `json:"second"`
	Scheduled int64 `json:"scheduled"`
	Dropped   int64 `json:"dropped"` // by original slot time
	Sent      int64 `json:"sent"`
	Completed int64 `json:"completed"`
	OK        int64 `json:"ok"`
	Null      int64 `json:"null_dispatched"`
}

type run struct {
	c                                           config
	client                                      *http.Client
	token                                       string
	start, end                                  time.Time
	mu                                          sync.Mutex
	seconds                                     []second
	objects                                     []int64
	seenSent, seenOK                            clientSet
	admitted, sent, ok, okInWindow, null        int64
	inflight, peak                              int
	late, capped, expired                       int64
	codes                                       map[int]int64
	errs                                        map[string]int64
	attempt, schedule, lag                      histogram
	success, failed, windowSuccess, windowError histogram
	attempts                                    []tracedAttempt
}

type tracedAttempt struct {
	slot, startedNS, finishedNS int64
	obj, status                 int
	failure                     string
	remaining                   *int64
}

func (r *run) bucket(t time.Time) *second {
	i := int(t.Sub(r.start) / time.Second)
	for len(r.seconds) <= i {
		r.seconds = append(r.seconds, second{Second: len(r.seconds)})
	}
	return &r.seconds[i]
}

func (r *run) object(slot uint64) int {
	if r.c.profile == "hot" {
		return 0
	}
	// SplitMix64 finalizer. Each (seed, slot) identifies the same object on rerun.
	z := slot + r.c.seed + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return int((z ^ (z >> 31)) % uint64(r.c.objects))
}

func (c config) requestID(slot int64) string {
	return c.prefix + "-" + strconv.FormatInt(slot, 10)
}

func (r *run) invoke(obj int, slot int64) (int, string, *int64) {
	reqBody := struct {
		Object   string         `json:"object_id"`
		ID       string         `json:"request_id"`
		Method   string         `json:"method"`
		Argument map[string]int `json:"argument"`
	}{"q" + strconv.Itoa(obj), r.c.requestID(slot), "spend", map[string]int{"amount": 1}}
	b, err := json.Marshal(reqBody)
	if err != nil {
		panic(err)
	}
	req, err := http.NewRequest(http.MethodPost, r.c.url+"/v1/invoke", bytes.NewReader(b))
	if err != nil {
		panic(err)
	}
	req.GetBody = nil // a reused connection failure must not replay the POST
	req.Header.Set("Authorization", "Bearer "+r.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client.Do(req)
	if err != nil {
		if os.IsTimeout(err) {
			return 0, "timeout", nil
		}
		return 0, "transport", nil
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if err != nil {
		if os.IsTimeout(err) {
			return resp.StatusCode, "timeout", nil
		}
		return resp.StatusCode, "response_read", nil
	}
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, "http_" + strconv.Itoa(resp.StatusCode), nil
	}
	var reply struct {
		Result struct {
			Remaining *int64 `json:"remaining"`
		} `json:"result"`
	}
	if len(body) > 65536 || json.Unmarshal(body, &reply) != nil || reply.Result.Remaining == nil || *reply.Result.Remaining < 0 {
		return resp.StatusCode, "invalid_response", nil
	}
	return resp.StatusCode, "", reply.Result.Remaining
}

func (r *run) attemptSlot(slot int64, client int, due time.Time) bool {
	r.mu.Lock()
	start := time.Now()
	closed := r.c.mode == "closed"
	if closed {
		due = start
	}
	if !start.Before(r.end) || !closed && start.Sub(due) > r.c.maxLag {
		if !closed {
			r.bucket(due).Dropped++
			if !start.Before(r.end) {
				r.expired++
			} else {
				r.late++
			}
		}
		r.mu.Unlock()
		return false
	}
	row := r.bucket(start)
	if closed {
		row.Scheduled++
	}
	r.admitted++
	r.inflight++
	if r.inflight > r.peak {
		r.peak = r.inflight
	}
	r.lag.record(start.Sub(due))
	if r.c.mode == "null" {
		row.Null++
		r.null++
		r.inflight--
		r.mu.Unlock()
		return true
	}
	r.sent++
	row.Sent++
	r.seenSent.add(client)
	r.mu.Unlock()

	obj := r.object(uint64(slot))
	status, failure, remaining := r.invoke(obj, slot)
	finish := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.c.traceRequests {
		r.attempts = append(r.attempts, tracedAttempt{slot: slot, obj: obj, startedNS: start.UnixNano(),
			finishedNS: finish.UnixNano(), status: status, failure: failure, remaining: remaining})
	}
	r.inflight--
	row = r.bucket(finish)
	row.Completed++
	r.attempt.record(finish.Sub(start))
	r.schedule.record(finish.Sub(due))
	if status != 0 {
		r.codes[status]++
	}
	if failure != "" {
		r.errs[failure]++
		r.failed.record(finish.Sub(start))
		if finish.Before(r.end) {
			r.windowError.record(finish.Sub(start))
		}
		return true
	}
	r.ok++
	r.success.record(finish.Sub(start))
	row.OK++
	if finish.Before(r.end) {
		r.okInWindow++
		r.windowSuccess.record(finish.Sub(start))
	}
	r.objects[obj]++
	r.seenOK.add(client)
	return true
}

// A logical client belongs to the same process on every pass through the population.
func (c config) localClients() int { return (c.clients-1-c.shardIndex)/c.shards + 1 }

func (c config) globalSlot(local int64) int64 {
	if c.shards == 1 {
		return local
	}
	n := int64(c.localClients())
	return local/n*int64(c.clients) + local%n*int64(c.shards) + int64(c.shardIndex)
}

// Count shard slots in the global prefix [0, global). The final cycle can be partial.
func (c config) localPrefix(global int64) int64 {
	if c.shards == 1 {
		return global
	}
	n := int64(c.clients)
	count := global / n * int64(c.localClients())
	tail := global%n - int64(c.shardIndex)
	if tail > 0 {
		count += (tail-1)/int64(c.shards) + 1
	}
	return count
}

// Slots are numbered round-robin. Use integer arithmetic at the nanosecond boundary.
func (r *run) due(local int64) time.Time {
	slot := r.c.globalSlot(local)
	hi, lo := bits.Mul64(uint64(slot), uint64(r.c.period))
	q, _ := bits.Div64(hi, lo, uint64(r.c.clients))
	return r.start.Add(time.Duration(q))
}

// Number of slots with due time strictly earlier than d from the origin.
func (r *run) before(d time.Duration) int64 { return r.c.localPrefix(r.globalBefore(d)) }

func (r *run) globalBefore(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(uint64(d), uint64(r.c.clients))
	p := uint64(r.c.period)
	if hi >= p {
		return math.MaxInt64
	}
	q, rem := bits.Div64(hi, lo, p)
	if q >= math.MaxInt64 {
		return math.MaxInt64
	}
	if rem != 0 {
		q++
	}
	return int64(q)
}

func (r *run) dropRange(first, end int64, expired bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if expired {
		r.expired += end - first
	} else {
		r.late += end - first
	}
	for first < end {
		due := r.due(first)
		row := r.bucket(due)
		next := min(end, r.before(time.Duration(row.Second+1)*time.Second))
		row.Dropped += next - first
		first = next
	}
}

func (r *run) open(wg *sync.WaitGroup) {
	limit := make(chan struct{}, r.c.cap)
	planned := r.before(r.c.duration)
	for slot := int64(0); slot < planned; {
		now := time.Now()
		if !now.Before(r.end) {
			r.dropRange(slot, planned, true)
			break
		}
		if cutoff := r.before(now.Sub(r.start) - r.c.maxLag); slot < cutoff {
			r.dropRange(slot, cutoff, false)
			slot = cutoff
			continue
		}
		due := r.due(slot)
		if now.Before(due) {
			time.Sleep(due.Sub(now))
			continue
		}
		select {
		case limit <- struct{}{}:
			wg.Add(1)
			go func(s int64, t time.Time) {
				defer wg.Done()
				r.attemptSlot(s, int(s%int64(r.c.clients)), t)
				<-limit
			}(r.c.globalSlot(slot), due)
		default:
			r.mu.Lock()
			r.capped++
			r.bucket(due).Dropped++
			r.mu.Unlock()
		}
		slot++
	}
}

// Allocate a word only when a logical client in that block makes an attempt.
type clientSet map[int]uint64

func (s clientSet) add(client int) { s[client/64] |= uint64(1) << uint(client%64) }
func (s clientSet) count() int {
	var total int
	for _, word := range s {
		total += bits.OnesCount64(word)
	}
	return total
}

// Count the client side of each successful TCP dial until the transport closes
// the socket, including any time it spent in the idle pool.
type tcpStats struct {
	dialer               net.Dialer
	mu                   sync.Mutex
	opened, active, peak int64
}

func (s *tcpStats) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	c, err := s.dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.opened++
	s.active++
	s.peak = max(s.peak, s.active)
	s.mu.Unlock()
	return &countedConn{Conn: c, stats: s}, nil
}

type countedConn struct {
	net.Conn
	stats *tcpStats
	once  sync.Once
	err   error
}

func (c *countedConn) Close() error {
	c.once.Do(func() {
		c.err = c.Conn.Close()
		c.stats.mu.Lock()
		c.stats.active--
		c.stats.mu.Unlock()
	})
	return c.err
}

func waitForStartFile(c config) (int64, error) {
	// All clients are initialized when they report ready. The launcher publishes
	// the same future deadline atomically after receiving the final readiness file.
	if err := os.WriteFile(filepath.Join(c.out, "ready"), []byte("ready\n"), 0644); err != nil {
		return 0, err
	}
	deadline := time.Now().Add(time.Minute)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(c.startFile)
		if err == nil {
			return strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
		}
		if !os.IsNotExist(err) {
			return 0, err
		}
		time.Sleep(10 * time.Millisecond)
	}
	return 0, errors.New("launcher did not publish the start time within 1min")
}

func (r *run) saveAttempts() error {
	file, err := os.Create(filepath.Join(r.c.out, "attempts.jsonl"))
	if err != nil {
		return err
	}
	buffer := bufio.NewWriter(file)
	encoder := json.NewEncoder(buffer)
	for _, a := range r.attempts {
		row := struct {
			RequestID  string `json:"request_id"`
			ObjectID   string `json:"object_id"`
			StartedNS  int64  `json:"started_unix_ns"`
			FinishedNS int64  `json:"finished_unix_ns"`
			HTTPStatus int    `json:"http_status"`
			Error      string `json:"error,omitempty"`
			Remaining  *int64 `json:"remaining,omitempty"`
		}{r.c.requestID(a.slot), "q" + strconv.Itoa(a.obj), a.startedNS, a.finishedNS, a.status, a.failure, a.remaining}
		if err := encoder.Encode(row); err != nil {
			return errors.Join(err, file.Close())
		}
	}
	return errors.Join(buffer.Flush(), file.Close())
}

func execute(c config) error {
	if c.mode == "echo" {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return err
		}
		server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Method != http.MethodPost || req.URL.Path != "/v1/invoke" {
				http.NotFound(w, req)
				return
			}
			if _, err := io.Copy(io.Discard, req.Body); err != nil {
				http.Error(w, "request body", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"result":{"remaining":1}}`)
		})}
		go server.Serve(listener)
		defer server.Close()
		c.url = "http://" + listener.Addr().String()
	}
	var tcp tcpStats
	transport := &http.Transport{DialContext: tcp.dial, MaxIdleConns: c.cap, MaxIdleConnsPerHost: c.cap, MaxConnsPerHost: c.cap, IdleConnTimeout: 30 * time.Second}
	defer transport.CloseIdleConnections()
	r := run{c: c, token: os.Getenv("DURO_TOKEN"), client: &http.Client{
		Transport: transport, Timeout: c.timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		objects: make([]int64, c.objects), seenSent: make(clientSet), seenOK: make(clientSet),
		codes: make(map[int]int64), errs: make(map[string]int64)}
	var wg, ready sync.WaitGroup
	gate := make(chan struct{})
	if c.mode == "closed" {
		wg.Add(c.localClients())
		ready.Add(c.localClients())
		for localID := 0; localID < c.localClients(); localID++ {
			id := localID*c.shards + c.shardIndex
			go func(id int) {
				defer wg.Done()
				ready.Done()
				<-gate
				for slot := int64(id); r.attemptSlot(slot, id, time.Time{}); slot += int64(c.clients) {
				}
			}(id)
		}
		ready.Wait()
	}
	if c.startFile != "" {
		var err error
		c.startAtNS, err = waitForStartFile(c)
		if err != nil {
			return err
		}
	}
	now := time.Now()
	r.start = now
	if c.startAtNS != 0 {
		// Keep a monotonic origin for durations and the exact coordinated wall time for logs.
		r.start = now.Add(time.Unix(0, c.startAtNS).Sub(now))
		time.Sleep(time.Until(r.start))
	}
	startLag := time.Since(r.start)
	r.end = r.start.Add(c.duration)
	close(gate)
	if c.mode != "closed" {
		r.open(&wg)
	}
	time.Sleep(time.Until(r.end))
	wg.Wait()
	finish := time.Now()
	tcp.mu.Lock()
	connectionsOpened, peakConnections := tcp.opened, tcp.peak
	tcp.mu.Unlock()
	// Fill planned slots into immutable one-second buckets after all writers drain.
	r.bucket(r.end.Add(-time.Nanosecond))
	var planned, completed, dropped int64
	for i := range r.seconds {
		row := &r.seconds[i]
		if c.mode != "closed" {
			left := min(time.Duration(i)*time.Second, c.duration)
			right := min(time.Duration(i+1)*time.Second, c.duration)
			row.Scheduled = r.before(right) - r.before(left)
		}
		planned += row.Scheduled
		completed += row.Completed
		dropped += row.Dropped
	}
	uniquePlanned := min(int64(c.localClients()), planned)
	if c.mode == "closed" {
		uniquePlanned = int64(r.seenSent.count())
	}
	if planned != r.admitted+dropped || r.sent != completed || r.admitted != r.sent+r.null || dropped != r.late+r.expired+r.capped {
		return errors.New("slot accounting mismatch")
	}
	target := 0.0
	if c.mode != "closed" {
		target = float64(c.localClients()) / c.period.Seconds()
	}
	objectOK := make(map[string]int64)
	for i, n := range r.objects {
		if n > 0 {
			objectOK["q"+strconv.Itoa(i)] = n
		}
	}
	wall := finish.Sub(r.start).Seconds()
	m := map[string]any{
		"shards": c.shards, "shard_index": c.shardIndex, "global_clients": c.clients, "start_at_unix_ns": r.start.UnixNano(), "start_lag_ms": float64(startLag) / 1e6, "service_layout_version": 1,
		"mode": c.mode, "clients": c.localClients(), "profile": c.profile, "objects": c.objects, "cap": c.cap, "seed": c.seed, "prefix": c.prefix,
		"period_s": c.period.Seconds(), "duration_s": c.duration.Seconds(), "timeout_s": c.timeout.Seconds(), "max_lag_ms": float64(c.maxLag) / 1e6, "target_rps": target,
		"tcp_connections_opened": connectionsOpened, "peak_tcp_connections": peakConnections,
		"start_utc": r.start.UTC(), "end_utc": r.end.UTC(), "drained_utc": finish.UTC(), "wall_s": wall, "drain_s": finish.Sub(r.end).Seconds(),
		"scheduled": planned, "admitted": r.admitted, "sent": r.sent, "completed": completed, "ok": r.ok, "ok_in_window": r.okInWindow,
		"dropped": dropped, "dropped_cap": r.capped, "dropped_late": r.late, "dropped_end": r.expired,
		"errors": r.sent - r.ok, "error_kinds": r.errs, "http_codes": r.codes, "timeouts": r.errs["timeout"], "null_dispatched": r.null,
		"goodput_rps": float64(r.okInWindow) / c.duration.Seconds(), "drained_goodput_rps": float64(r.ok) / wall, "peak_inflight": r.peak,
		"unique_scheduled": uniquePlanned, "unique_sent": r.seenSent.count(), "unique_ok": r.seenOK.count(), "object_ok": objectOK,
	}
	r.attempt.export(m, "")
	r.schedule.export(m, "schedule_")
	r.lag.export(m, "lag_")
	r.success.export(m, "success_")
	r.failed.export(m, "error_")
	r.windowSuccess.export(m, "window_success_")
	r.windowError.export(m, "window_error_")
	if err := os.MkdirAll(c.out, 0755); err != nil {
		return err
	}
	for name, v := range map[string]any{"seconds.json": r.seconds, "summary.json": m} {
		b, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return err
		}
		if err = os.WriteFile(filepath.Join(c.out, name), append(b, '\n'), 0644); err != nil {
			return err
		}
	}
	if c.traceRequests {
		return r.saveAttempts()
	}
	return nil
}

func main() {
	c, err := parse()
	if err == nil {
		err = execute(c)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
