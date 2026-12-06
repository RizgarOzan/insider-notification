package itest

// Crash-safety proof. These tests are slow and are skipped unless CRASH_PROOF=1:
//
//	CRASH_PROOF=1 REQUIRE_DB=1 TEST_DATABASE_URL=... go test ./internal/itest -run TestCrashProof -v -timeout 20m
//
// The workers run as separate OS processes (this test binary re-executed) and are killed with
// SIGKILL while sends are in flight. The provider is an in-process HTTP server that counts every
// request per Idempotency-Key. Nothing is mocked below the HTTP boundary: the real store, the real
// worker pool, the real provider client and a real Postgres.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"insider-notification/internal/domain"
	"insider-notification/internal/observ"
	"insider-notification/internal/provider"
	"insider-notification/internal/store"
	"insider-notification/internal/worker"
)

// TestMain doubles as the entry point of a worker child process.
func TestMain(m *testing.M) {
	if os.Getenv("CRASH_CHILD") == "1" {
		runChild()
		return
	}
	os.Exit(m.Run())
}

// runChild is a worker process: same pool, store and HTTP client as cmd/server, no API.
// It never exits on its own; the parent kills it.
func runChild() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "child:", err)
		os.Exit(2)
	}
	lease, _ := time.ParseDuration(os.Getenv("CRASH_LEASE"))
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := worker.Config{RatePerSec: 1000, MaxAttempts: 8, Lease: lease,
		PollInterval: 20 * time.Millisecond, ReapInterval: 200 * time.Millisecond, BatchSize: 20, Parallel: 20}
	worker.New(cfg, store.New(pool), provider.NewHTTP(os.Getenv("CRASH_PROVIDER"), 10*time.Second), log, observ.NewMetrics()).Run(ctx)
}

// recordingProvider counts requests per Idempotency-Key (the notification id).
type recordingProvider struct {
	srv       *httptest.Server
	mu        sync.Mutex
	requests  map[string]int
	total     atomic.Int64
	dedupe    bool // honour Idempotency-Key: a repeated key is answered but not "delivered" again
	delivered map[string]int
	delay     time.Duration

	// 429 window: while now is in [rlStart, rlEnd) every request is answered 429.
	rlMu           sync.Mutex
	rlStart, rlEnd time.Time
	rl429, rlFirst atomic.Int64
	retryAfter     string
}

func newRecordingProvider(dedupe bool, delay time.Duration) *recordingProvider {
	p := &recordingProvider{requests: map[string]int{}, delivered: map[string]int{}, dedupe: dedupe, delay: delay}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.total.Add(1)
		p.rlMu.Lock()
		limited := !p.rlStart.IsZero() && !time.Now().Before(p.rlStart) && time.Now().Before(p.rlEnd)
		p.rlMu.Unlock()
		if limited {
			p.rl429.Add(1)
			if time.Since(p.rlStart) < time.Second {
				p.rlFirst.Add(1)
			}
			w.Header().Set("Retry-After", p.retryAfter)
			http.Error(w, "slow down", http.StatusTooManyRequests)
			return
		}
		if p.delay > 0 { // jitter so sends are really in flight when the kill lands
			time.Sleep(p.delay/2 + time.Duration(rand.Int64N(int64(p.delay))))
		}
		key := r.Header.Get("Idempotency-Key")
		p.mu.Lock()
		p.requests[key]++
		if !p.dedupe || p.delivered[key] == 0 {
			p.delivered[key]++
		}
		p.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, `{"messageId":"m-%s","status":"accepted"}`, key)
	}))
	return p
}

type crashResult struct {
	Scenario       string  `json:"scenario"`
	Seed           int     `json:"trial"`
	Messages       int     `json:"messages"`
	Kills          int     `json:"workerKills"`
	ProviderDedupe bool    `json:"providerHonoursIdempotencyKey"`
	Sent           int     `json:"sent"`
	Failed         int     `json:"failed"`
	NotTerminal    int     `json:"notTerminal"`
	ProviderRecv   int     `json:"providerDistinctMessages"`
	ProviderCalls  int     `json:"providerRequests"`
	SentNeverRecv  int     `json:"sentButProviderNeverGotIt"`
	DuplicateCalls int     `json:"duplicateProviderRequests"`
	DupMessages    int     `json:"messagesRequestedMoreThanOnce"`
	DupDelivered   int     `json:"extraDeliveriesVisibleToRecipient"`
	RowsRecovered  int     `json:"rowsRecoveredAfterLeaseExpiry"`
	DrainSeconds   float64 `json:"secondsUntilAllTerminal"`
	LeaseSeconds   float64 `json:"leaseSeconds"`
}

func startChild(t *testing.T, provURL string, lease time.Duration) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "CRASH_CHILD=1", "CRASH_PROVIDER="+provURL, "CRASH_LEASE="+lease.String())
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	return cmd
}

func createBatches(t *testing.T, e *env, n int) {
	t.Helper()
	for sent := 0; sent < n; sent += 1000 {
		var items []domain.NewNotification
		for i := 0; i < 1000 && sent+i < n; i++ {
			items = append(items, sms("m"+strconv.Itoa(sent+i)))
		}
		if code, _ := e.call(t, "POST", "/api/v1/notifications/batch", map[string]any{"notifications": items}, nil, nil); code != 202 {
			t.Fatalf("batch: %d", code)
		}
	}
}

func counts(t *testing.T, e *env) (sent, failed, notTerminal int) {
	t.Helper()
	rows, err := e.pool.Query(context.Background(), `SELECT status, count(*) FROM notifications GROUP BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		var c int
		rows.Scan(&s, &c)
		switch domain.Status(s) {
		case domain.StatusSent:
			sent = c
		case domain.StatusFailed:
			failed = c
		default:
			notTerminal += c
		}
	}
	return
}

// runCrash queues n messages, runs two worker processes, SIGKILLs a random one every 0.4-0.9 s
// (starting a replacement each time) and waits until every row is terminal.
func runCrash(t *testing.T, scenario string, trial, n, kills int, dedupe bool, lease time.Duration) crashResult {
	e := setup(t)
	prov := newRecordingProvider(dedupe, 60*time.Millisecond)
	defer prov.srv.Close()
	createBatches(t, e, n)

	start := time.Now()
	procs := []*exec.Cmd{startChild(t, prov.srv.URL, lease), startChild(t, prov.srv.URL, lease)}
	var reaped sync.WaitGroup
	reap := func(c *exec.Cmd) { reaped.Add(1); go func() { defer reaped.Done(); c.Wait() }() }
	done := 0
	for done < kills {
		time.Sleep(400*time.Millisecond + time.Duration(rand.Int64N(int64(500*time.Millisecond))))
		if _, _, nt := counts(t, e); nt == 0 {
			break // everything already finished: nothing left to kill mid-send
		}
		i := rand.IntN(len(procs))
		_ = procs[i].Process.Signal(syscall.SIGKILL)
		reap(procs[i])
		procs[i] = startChild(t, prov.srv.URL, lease)
		done++
	}
	deadline := time.Now().Add(3 * time.Minute)
	for {
		if _, _, nt := counts(t, e); nt == 0 {
			break
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	drain := time.Since(start).Seconds()
	for _, p := range procs {
		_ = p.Process.Signal(syscall.SIGKILL)
		reap(p)
	}
	reaped.Wait()

	r := crashResult{Scenario: scenario, Seed: trial, Messages: n, Kills: done, ProviderDedupe: dedupe,
		DrainSeconds: drain, LeaseSeconds: lease.Seconds()}
	r.Sent, r.Failed, r.NotTerminal = counts(t, e)

	prov.mu.Lock()
	r.ProviderRecv = len(prov.requests)
	for _, c := range prov.requests {
		r.ProviderCalls += c
		if c > 1 {
			r.DupMessages++
			r.DuplicateCalls += c - 1
		}
	}
	for _, c := range prov.delivered {
		if c > 1 {
			r.DupDelivered += c - 1
		}
	}
	sentIDs, err := e.pool.Query(context.Background(), `SELECT id FROM notifications WHERE status = 'sent'`)
	if err != nil {
		t.Fatal(err)
	}
	for sentIDs.Next() {
		var id string
		sentIDs.Scan(&id)
		if prov.requests[id] == 0 {
			r.SentNeverRecv++
		}
	}
	sentIDs.Close()
	prov.mu.Unlock()
	e.pool.QueryRow(context.Background(), `SELECT count(*) FROM notifications WHERE last_error LIKE 'lease expired%' OR attempts > 1`).Scan(&r.RowsRecovered)
	return r
}

func report(t *testing.T, v any) {
	b, _ := json.Marshal(v)
	t.Logf("RESULT %s", b)
	if f := os.Getenv("CRASH_PROOF_OUT"); f != "" {
		fh, err := os.OpenFile(f, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err == nil {
			fmt.Fprintln(fh, string(b))
			fh.Close()
		}
	}
}

func needProof(t *testing.T) {
	if os.Getenv("CRASH_PROOF") != "1" {
		t.Skip("slow crash proof; set CRASH_PROOF=1")
	}
}

// Control: no kills. Establishes that duplicates only appear when workers die.
func TestCrashProofControl(t *testing.T) {
	needProof(t)
	r := runCrash(t, "control-no-kill", 1, 2000, 0, false, 2*time.Second)
	report(t, r)
	if r.Sent != r.Messages || r.DuplicateCalls != 0 {
		t.Fatalf("control run not clean: %+v", r)
	}
}

// Workers killed with SIGKILL mid-send, five independent trials, provider does NOT dedupe.
func TestCrashProofKills(t *testing.T) {
	needProof(t)
	for trial := 1; trial <= 5; trial++ {
		r := runCrash(t, "sigkill-provider-no-dedupe", trial, 2000, 10, false, 2*time.Second)
		report(t, r)
		if r.NotTerminal != 0 || r.SentNeverRecv != 0 {
			t.Fatalf("lost messages: %+v", r)
		}
	}
}

// Same kills, provider honours the Idempotency-Key the service already sends.
func TestCrashProofKillsProviderDedupe(t *testing.T) {
	needProof(t)
	for trial := 1; trial <= 5; trial++ {
		r := runCrash(t, "sigkill-provider-dedupes-key", trial, 2000, 10, true, 2*time.Second)
		report(t, r)
		if r.NotTerminal != 0 || r.SentNeverRecv != 0 || r.DupDelivered != 0 {
			t.Fatalf("unexpected: %+v", r)
		}
	}
}

type apiIdemResult struct {
	Scenario      string `json:"scenario"`
	LogicalOrders int    `json:"logicalOrders"`
	RequestsSent  int    `json:"createRequestsSent"`
	RowsCreated   int    `json:"notificationRowsCreated"`
	Replayed      int    `json:"responsesMarkedReplayed"`
}

// A client that retries a create whose response was lost: every order is posted twice, concurrently.
func TestCrashProofAPIIdempotency(t *testing.T) {
	needProof(t)
	const orders = 500
	for _, useKey := range []bool{true, false} {
		e := setup(t)
		var wg sync.WaitGroup
		var replayed atomic.Int64
		for i := 0; i < orders; i++ {
			for try := 0; try < 2; try++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					var h map[string]string
					if useKey {
						h = map[string]string{"Idempotency-Key": "order-" + strconv.Itoa(i)}
					}
					var out domain.Notification
					code, hdr := e.call(t, "POST", "/api/v1/notifications", sms("order "+strconv.Itoa(i)), h, &out)
					if code != 202 {
						t.Errorf("create: %d", code)
					}
					if hdr.Get("Idempotent-Replayed") == "true" {
						replayed.Add(1)
					}
				}()
			}
		}
		wg.Wait()
		var rows int
		e.pool.QueryRow(context.Background(), `SELECT count(*) FROM notifications`).Scan(&rows)
		name := "idempotency-key-off"
		if useKey {
			name = "idempotency-key-on"
		}
		report(t, apiIdemResult{name, orders, orders * 2, rows, int(replayed.Load())})
		if useKey && rows != orders {
			t.Fatalf("with a key, %d orders made %d rows", orders, rows)
		}
	}
}

type backpressureResult struct {
	Scenario           string  `json:"scenario"`
	Messages           int     `json:"messages"`
	Window429Seconds   float64 `json:"providerAnswers429ForSeconds"`
	RetryAfterSeconds  string  `json:"retryAfter"`
	Requests429        int64   `json:"requestsAnswered429"`
	Requests429First1s int64   `json:"requestsAnswered429InFirstSecondOfWindow"`
	MaxAttempts        int     `json:"maxAttemptsOnAnyRow"`
	Sent               int     `json:"sent"`
	Failed             int     `json:"failed"`
	NotTerminal        int     `json:"notTerminal"`
	DrainSeconds       float64 `json:"secondsUntilAllSent"`
}

// The provider answers 429 (Retry-After: 2) for 8 seconds in the middle of a run. The channel
// should stop calling it, spend no attempts on the 429s, and finish everything afterwards.
func TestCrashProofBackpressure429(t *testing.T) {
	needProof(t)
	e := setup(t)
	prov := newRecordingProvider(false, 20*time.Millisecond)
	defer prov.srv.Close()
	const n = 1000
	createBatches(t, e, n)

	prov.retryAfter = "2"
	windowStart := time.Now().Add(1500 * time.Millisecond)
	const window = 8 * time.Second
	prov.rlMu.Lock()
	prov.rlStart, prov.rlEnd = windowStart, windowStart.Add(window)
	prov.rlMu.Unlock()
	start := time.Now()
	cfg := worker.Config{RatePerSec: 100, MaxAttempts: 8, Lease: 30 * time.Second, PollInterval: 20 * time.Millisecond,
		ReapInterval: 200 * time.Millisecond, BatchSize: 20, Parallel: 20}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		worker.New(cfg, e.store, provider.NewHTTP(prov.srv.URL, 10*time.Second), e.log, e.metrics).Run(ctx)
	}()
	defer func() { cancel(); <-done }()

	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		if _, _, nt := counts(t, e); nt == 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	r := backpressureResult{Scenario: "429-window", Messages: n, Window429Seconds: window.Seconds(), RetryAfterSeconds: prov.retryAfter,
		Requests429: prov.rl429.Load(), Requests429First1s: prov.rlFirst.Load(), DrainSeconds: time.Since(start).Seconds()}
	r.Sent, r.Failed, r.NotTerminal = counts(t, e)
	e.pool.QueryRow(context.Background(), `SELECT coalesce(max(attempts),0) FROM notifications`).Scan(&r.MaxAttempts)
	report(t, r)
	if r.Sent != n {
		t.Fatalf("not all sent: %+v", r)
	}
}
