package database

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type patroniNode struct {
	api  string
	host string
	port uint16
}

type primaryIdentity struct {
	node     patroniNode
	system   string
	timeline int
}

type PrimaryManager struct {
	nodes  []patroniNode
	config *pgxpool.Config
	client *http.Client

	probeMu      sync.Mutex
	pending      map[patroniNode]*probeBatch
	observeProbe func(time.Duration, int)

	mu             sync.Mutex
	system         string
	expectedSystem string
	identity       primaryIdentity
	ordinary       *pgxpool.Pool
	reserved       *pgxpool.Pool
	retired        sync.WaitGroup
}

func NewPrimaryManager(dsn, addresses, expectedSystem string) (*PrimaryManager, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil || len(config.ConnConfig.Fallbacks) != 0 &&
		!(len(config.ConnConfig.Fallbacks) == 1 && config.ConnConfig.Fallbacks[0].TLSConfig == nil &&
			config.ConnConfig.Fallbacks[0].Host == config.ConnConfig.Host &&
			config.ConnConfig.Fallbacks[0].Port == config.ConnConfig.Port) {
		return nil, errors.New("Patroni requires one PostgreSQL connection template")
	}
	config.ConnConfig.Fallbacks = nil
	trackWarnings(config)
	manager := &PrimaryManager{pending: make(map[patroniNode]*probeBatch), config: config, expectedSystem: expectedSystem, client: &http.Client{
		Timeout:       2 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	seen := map[patroniNode]bool{}
	for _, entry := range strings.Split(addresses, ",") {
		api, pgAddress, ok := strings.Cut(strings.TrimSpace(entry), "|")
		endpoint, err := url.Parse(api)
		host, portText, portErr := net.SplitHostPort(pgAddress)
		port, numberErr := strconv.ParseUint(portText, 10, 16)
		if !ok || err != nil || endpoint.Host == "" || (endpoint.Scheme != "https" && endpoint.Scheme != "http") ||
			endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" ||
			portErr != nil || numberErr != nil || host == "" || port == 0 {
			return nil, errors.New("invalid Patroni topology; expected REST_URL|POSTGRES_HOST:PORT")
		}
		node := patroniNode{api: strings.TrimRight(api, "/"), host: host, port: uint16(port)}
		if seen[node] {
			return nil, errors.New("duplicate Patroni node")
		}
		seen[node] = true
		manager.nodes = append(manager.nodes, node)
	}
	return manager, nil
}

// SetProbeObserver configures diagnostics before the first Bind.
func (m *PrimaryManager) SetProbeObserver(observe func(time.Duration, int)) {
	m.observeProbe = observe
}

type probeBatch struct {
	done     chan struct{}
	waiters  int
	cancel   context.CancelFunc
	identity primaryIdentity
	err      error
}

// Only share a probe that STARTS after every participant joined. In
// particular, a post-WAL verification cannot reuse an in-flight GET.
func (m *PrimaryManager) identify(ctx context.Context, node patroniNode) (primaryIdentity, error) {
	m.probeMu.Lock()
	batch, running := m.pending[node]
	if batch == nil {
		batch = &probeBatch{done: make(chan struct{})}
		m.pending[node] = batch
	}
	batch.waiters++
	if !running {
		go m.probeLoop(node)
	}
	m.probeMu.Unlock()
	select {
	case <-batch.done:
		if ctx.Err() != nil {
			return primaryIdentity{}, ctx.Err()
		}
		return batch.identity, batch.err
	case <-ctx.Done():
		m.probeMu.Lock()
		batch.waiters--
		if batch.waiters == 0 && batch.cancel != nil {
			batch.cancel()
		}
		m.probeMu.Unlock()
		return primaryIdentity{}, ctx.Err()
	}
}

func (m *PrimaryManager) probeLoop(node patroniNode) {
	for {
		m.probeMu.Lock()
		batch := m.pending[node]
		if batch == nil || batch.waiters == 0 {
			delete(m.pending, node)
			m.probeMu.Unlock()
			return
		}
		// nil means busy, with no callers yet waiting for the next round.
		m.pending[node] = nil
		ctx, cancel := context.WithCancel(context.Background())
		batch.cancel = cancel
		n := batch.waiters
		m.probeMu.Unlock()

		start := time.Now()
		batch.identity, batch.err = m.fetchIdentity(ctx, node)
		cancel()
		close(batch.done)
		if m.observeProbe != nil {
			m.observeProbe(time.Since(start), n)
		}
	}
}

func (m *PrimaryManager) fetchIdentity(ctx context.Context, node patroniNode) (primaryIdentity, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, node.api+"/primary", nil)
	if err != nil {
		return primaryIdentity{}, err
	}
	response, err := m.client.Do(req)
	if err != nil {
		return primaryIdentity{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return primaryIdentity{}, ErrUnconfirmed
	}
	var info struct {
		Role     string `json:"role"`
		System   string `json:"database_system_identifier"`
		Timeline int    `json:"timeline"`
	}
	err = json.NewDecoder(io.LimitReader(response.Body, 64<<10)).Decode(&info)
	if err != nil || info.Role != "primary" || info.System == "" || info.Timeline <= 0 {
		return primaryIdentity{}, ErrUnconfirmed
	}
	return primaryIdentity{node: node, system: info.System, timeline: info.Timeline}, nil
}

func (m *PrimaryManager) discover(ctx context.Context) (primaryIdentity, error) {
	// Probe peers concurrently within a fraction of the operation budget.
	// Keep checking for conflicting replies in that window, leaving time
	// to verify the selected primary and confirm the SQL operation.
	budget := 200 * time.Millisecond
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(deadline)/3)
	}
	probe, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	results := make(chan primaryIdentity, len(m.nodes))
	for _, node := range m.nodes {
		go func() {
			identity, _ := m.identify(probe, node)
			results <- identity
		}()
	}
	var primary primaryIdentity
	for range m.nodes {
		found := <-results
		if found.system == "" {
			continue
		}
		if primary.system != "" {
			return primaryIdentity{}, ErrUnconfirmed
		}
		primary = found
	}
	if primary.system == "" || ctx.Err() != nil {
		return primaryIdentity{}, ErrUnconfirmed
	}
	return primary, nil
}

func (m *PrimaryManager) SetTracer(tracer pgx.QueryTracer) {
	// Configure before the first Bind.
	m.config.ConnConfig.Tracer = tracer
}

func (m *PrimaryManager) retireLocked() {
	if m.ordinary != nil {
		m.retired.Go(m.ordinary.Close)
		m.retired.Go(m.reserved.Close)
		m.ordinary, m.reserved = nil, nil
	}
}

func (m *PrimaryManager) Close() {
	m.mu.Lock()
	m.retireLocked()
	m.mu.Unlock()
	m.retired.Wait()
	m.client.CloseIdleConnections()
}

// Bind chooses a pool generation for a single RPC. Transaction confirmation
// still checks that generation on both sides of the database work.
func (m *PrimaryManager) Bind(ctx context.Context) (context.Context, error) {
	return m.bind(ctx, false)
}

func (m *PrimaryManager) BindReserved(ctx context.Context) (context.Context, error) {
	return m.bind(ctx, true)
}

func (m *PrimaryManager) bind(ctx context.Context, reserved bool) (context.Context, error) {
	identity, err := m.discover(ctx)
	if err != nil {
		return ctx, ErrUnconfirmed
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.expectedSystem != "" && identity.system != m.expectedSystem ||
		m.system != "" && identity.system != m.system ||
		identity.timeline < m.identity.timeline {
		return ctx, ErrUnconfirmed
	}
	if m.ordinary == nil || identity != m.identity {
		m.retireLocked()
		config := m.config.Copy()
		config.ConnConfig.Host, config.ConnConfig.Port = identity.node.host, identity.node.port
		if config.ConnConfig.TLSConfig != nil {
			tlsConfig := config.ConnConfig.TLSConfig.Clone()
			tlsConfig.ServerName = identity.node.host
			config.ConnConfig.TLSConfig = tlsConfig
		}
		ordinary, reserve, err := NewPools(ctx, config)
		if err != nil {
			return ctx, ErrUnconfirmed
		}
		m.identity, m.system = identity, identity.system
		m.ordinary, m.reserved = ordinary, reserve
	}
	pool := m.ordinary
	if reserved {
		pool = m.reserved
	}
	verify := func(ctx context.Context, conn *pgx.Conn) error {
		// A failed check rejects this operation and its connection. Only
		// discovery of a new identity replaces the shared pool generation.
		if err := m.verify(ctx, conn, identity); err != nil {
			return err
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.ordinary != pool && m.reserved != pool {
			return ErrUnconfirmed
		}
		return nil
	}
	return context.WithValue(ctx, primaryKey{}, &primarySession{pool: pool, verify: verify}), nil
}

func (m *PrimaryManager) verify(ctx context.Context, conn *pgx.Conn, expected primaryIdentity) error {
	if actual, err := m.identify(ctx, expected.node); err != nil || actual != expected {
		return ErrUnconfirmed
	}
	var system string
	var timeline int
	var writable, fsync, syncStandby bool
	err := conn.QueryRow(ctx, `
		SELECT (pg_control_system()).system_identifier::text,
		       ('x' || left(pg_walfile_name(pg_current_wal_lsn()), 8))::bit(32)::integer,
		       NOT pg_is_in_recovery() AND current_setting('transaction_read_only') = 'off',
		       current_setting('fsync') = 'on',
		       current_setting('synchronous_standby_names') <> '' AND EXISTS (
		           SELECT 1 FROM pg_stat_replication WHERE state = 'streaming' AND sync_state = 'sync'
		       )`).Scan(&system, &timeline, &writable, &fsync, &syncStandby)
	if err != nil || !writable || !fsync || !syncStandby || system != expected.system || timeline != expected.timeline {
		return ErrUnconfirmed
	}
	return nil
}

func (m *PrimaryManager) Check(ctx context.Context) error {
	bound, err := m.BindReserved(ctx)
	if err != nil {
		return err
	}
	return beginStorageTx(bound, nil, pgx.TxOptions{}, func(tx pgx.Tx) error {
		var version int
		if err := tx.QueryRow(bound, "SELECT version FROM duro_storage_schema WHERE singleton").Scan(&version); err != nil {
			return err
		}
		if version != len(migrations) {
			return ErrUnconfirmed
		}
		return nil
	})
}

func (m *PrimaryManager) ReadStats(ctx context.Context) (Stats, error) {
	bound, err := m.BindReserved(ctx)
	if err != nil {
		return Stats{}, err
	}
	return ReadStats(bound, nil)
}

func (m *PrimaryManager) Migrate(ctx context.Context) error {
	bound, err := m.Bind(ctx)
	if err != nil {
		return err
	}
	return Migrate(bound, nil)
}
