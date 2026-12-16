package database

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

type probeTransport func(*http.Request) (*http.Response, error)

func (f probeTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestProbeDoesNotShareInflightRoleAcrossBarrier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager, err := NewPrimaryManager("postgres://localhost/postgres?sslmode=disable", "http://pg:8008|pg:5432", "")
		if err != nil {
			t.Fatal(err)
		}
		defer manager.Close()
		var calls atomic.Int32
		release := make(chan struct{})
		manager.client.Transport = probeTransport(func(req *http.Request) (*http.Response, error) {
			n := calls.Add(1)
			if n == 1 {
				<-release
			}
			body := fmt.Sprintf(`{"role":"primary","database_system_identifier":"42","timeline":%d}`, n)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
		})
		get := func(ctx context.Context) <-chan int {
			result := make(chan int, 1)
			go func() {
				identity, _ := manager.identify(ctx, manager.nodes[0])
				result <- identity.timeline
			}()
			return result
		}
		old := get(t.Context())
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		canceled := get(ctx)
		a, b := get(t.Context()), get(t.Context())
		synctest.Wait()
		cancel()
		if <-canceled != 0 {
			t.Fatal("canceled caller got a primary")
		}
		close(release)
		if <-old != 1 || <-a != 2 || <-b != 2 || calls.Load() != 2 {
			t.Fatal("unexpected grouping or stale timeline")
		}
		if <-get(t.Context()) != 3 {
			t.Fatal("reused a completed response")
		}
	})
}

func TestProbeLastCancellationStopsRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, err := NewPrimaryManager("postgres://localhost/postgres?sslmode=disable", "http://pg:8008|pg:5432", "")
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		stopped := make(chan struct{})
		m.client.Transport = probeTransport(func(req *http.Request) (*http.Response, error) {
			<-req.Context().Done()
			close(stopped)
			return nil, req.Context().Err()
		})
		ctx, cancel := context.WithCancel(t.Context())
		go m.identify(ctx, m.nodes[0])
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case <-stopped:
		default:
			t.Fatal("orphaned request")
		}
	})
}
