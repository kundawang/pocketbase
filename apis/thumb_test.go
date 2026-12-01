package apis

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pocketbase/pocketbase/tools/filesystem"
)

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

// thumbTestImagePNG returns an encoded PNG image of the given size filled
// with a solid color.
func thumbTestImagePNG(t *testing.T, width, height int) []byte {
	t.Helper()

	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	draw.Draw(img, img.Bounds(), &image.Uniform{C: color.RGBA{R: 120, G: 60, B: 200, A: 255}}, image.Point{}, draw.Src)

	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("failed to encode test PNG: %v", err)
	}

	return buf.Bytes()
}

// thumbTestFS creates a new local filesystem rooted at a fresh temp dir and
// seeds it with a valid source PNG at sourceKey.
func thumbTestFS(t *testing.T, sourceKey string) (*filesystem.System, string) {
	t.Helper()

	dir := t.TempDir()

	fsys, err := filesystem.NewLocal(dir)
	if err != nil {
		t.Fatalf("failed to create local filesystem: %v", err)
	}
	t.Cleanup(func() { _ = fsys.Close() })

	if err := fsys.Upload(thumbTestImagePNG(t, 300, 200), sourceKey); err != nil {
		t.Fatalf("failed to upload source image: %v", err)
	}

	return fsys, dir
}

// waitUntil polls cond until it returns true or the timeout elapses.
func waitUntilThumb(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}

	if !cond() {
		t.Fatalf("timed out waiting for condition: %s", msg)
	}
}

// assertNoThumbTempFiles fails if any fileblob-style *.tmp file remains
// under the filesystem root (half-finished writes).
func assertNoThumbTempFiles(t *testing.T, root string) {
	t.Helper()

	var leftovers []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".tmp") {
			leftovers = append(leftovers, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("failed to walk %q: %v", root, err)
	}

	if len(leftovers) > 0 {
		t.Fatalf("found leftover temporary thumb files: %v", leftovers)
	}
}

// assertThumbIsValidPNG reads the key from fsys and verifies it is a PNG
// with the expected dimensions.
func assertThumbIsValidPNG(t *testing.T, fsys *filesystem.System, key string, wantWidth, wantHeight int) {
	t.Helper()

	r, err := fsys.GetReader(key)
	if err != nil {
		t.Fatalf("expected thumb %q to exist: %v", key, err)
	}
	defer r.Close()

	cfg, _, err := image.DecodeConfig(r)
	if err != nil {
		t.Fatalf("thumb %q is not a valid image: %v", key, err)
	}

	if cfg.Width != wantWidth || cfg.Height != wantHeight {
		t.Fatalf("thumb %q dimensions = %dx%d, want %dx%d", key, cfg.Width, cfg.Height, wantWidth, wantHeight)
	}
}

// controlledThumbGen is a controllable thumbnail generation function used by
// the coordinator tests. It records invocations/concurrency, can block until
// released or until its context is canceled, can fail, and optionally runs
// the real filesystem.CreateThumb against a seeded local filesystem.
type controlledThumbGen struct {
	calls     atomic.Int64
	active    atomic.Int64
	maxActive atomic.Int64

	started chan struct{}
	release chan struct{}

	block atomic.Bool
	fail  atomic.Bool

	genWG sync.WaitGroup

	fsys      *filesystem.System
	sourceKey string
	thumbKey  string
	thumbSize string
}

func newControlledThumbGen(fsys *filesystem.System, sourceKey, thumbKey, thumbSize string) *controlledThumbGen {
	h := &controlledThumbGen{
		started:   make(chan struct{}, 64),
		release:   make(chan struct{}),
		fsys:      fsys,
		sourceKey: sourceKey,
		thumbKey:  thumbKey,
		thumbSize: thumbSize,
	}
	h.block.Store(true)
	return h
}

func (h *controlledThumbGen) generate(ctx context.Context) error {
	h.genWG.Add(1)
	defer h.genWG.Done()

	h.calls.Add(1)

	current := h.active.Add(1)
	for {
		peak := h.maxActive.Load()
		if current <= peak || h.maxActive.CompareAndSwap(peak, current) {
			break
		}
	}
	defer h.active.Add(-1)

	select {
	case h.started <- struct{}{}:
	default:
	}

	if h.block.Load() {
		select {
		case <-h.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if h.fail.Load() {
		return errors.New("controlled thumb generation failure")
	}

	if h.fsys != nil {
		return h.fsys.CreateThumb(h.sourceKey, h.thumbKey, h.thumbSize)
	}

	return nil
}

func (h *controlledThumbGen) waitStarted(t *testing.T, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		select {
		case <-h.started:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for generation call #%d (total calls=%d)", i+1, h.calls.Load())
		}
	}
}

func (h *controlledThumbGen) waitGensFinished(t *testing.T) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		h.genWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for controlled generation goroutines to exit")
	}
}

// thumbCallResult is the result of one concurrent Wait invocation.
type thumbCallResult struct {
	index int
	err   error
}

// runConcurrentWaits starts n goroutines calling g.Wait with individually
// cancelable contexts and returns the cancel funcs, a results channel and
// the WaitGroup.
func runConcurrentWaits(
	t *testing.T,
	g *thumbGenerator,
	key string,
	n int,
	generate thumbGenFunc,
) ([]context.CancelFunc, chan thumbCallResult, *sync.WaitGroup) {
	t.Helper()

	cancels := make([]context.CancelFunc, n)
	results := make(chan thumbCallResult, n)
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancels[i] = cancel

		wg.Add(1)
		go func(i int, ctx context.Context) {
			defer wg.Done()
			results <- thumbCallResult{index: i, err: g.Wait(ctx, key, generate)}
		}(i, ctx)
	}

	return cancels, results, &wg
}

func drainThumbResults(t *testing.T, results chan thumbCallResult, n int) []error {
	t.Helper()

	errs := make([]error, n)
	for i := 0; i < n; i++ {
		select {
		case res := <-results:
			errs[res.index] = res.err
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for Wait result #%d", i)
		}
	}
	return errs
}

// ---------------------------------------------------------------------------
// Coordinator scenario tests
// ---------------------------------------------------------------------------

// TestThumbGeneratorSameKeyGeneratedOnce verifies that N concurrent requests
// for the same thumb key share a single generation execution and all receive
// the successful result.
func TestThumbGeneratorSameKeyGeneratedOnce(t *testing.T) {
	t.Parallel()

	sourceKey := "col/rec/original.png"
	thumbKey := "col/rec/thumbs_original.png/50x50_original.png"
	fsys, dir := thumbTestFS(t, sourceKey)

	g := newThumbGenerator(8, 5*time.Second)
	h := newControlledThumbGen(fsys, sourceKey, thumbKey, "50x50")

	const n = 12
	_, results, wg := runConcurrentWaits(t, g, thumbKey, n, h.generate)

	h.waitStarted(t, 1)
	waitUntilThumb(t, time.Second, func() bool {
		return g.waiterCount(thumbKey) == n
	}, "all concurrent waiters registered")

	// release the single shared generation
	close(h.release)

	wg.Wait()
	errs := drainThumbResults(t, results, n)

	for i, err := range errs {
		if err != nil {
			t.Fatalf("waiter %d expected success, got %v", i, err)
		}
	}

	if calls := h.calls.Load(); calls != 1 {
		t.Fatalf("expected the same thumb to be generated exactly once, got %d calls", calls)
	}

	waitUntilThumb(t, time.Second, func() bool {
		return g.activeTasks() == 0
	}, "task registry drained after completion")

	h.waitGensFinished(t)
	assertThumbIsValidPNG(t, fsys, thumbKey, 50, 50)
	assertNoThumbTempFiles(t, dir)
}

// TestThumbGeneratorFirstWaiterCanceled is the core regression scenario:
// canceling the first (leader) request must only end that request's wait;
// the shared generation keeps running for the other online requests and
// they all receive the generated thumb.
func TestThumbGeneratorFirstWaiterCanceled(t *testing.T) {
	t.Parallel()

	sourceKey := "col/rec/original.png"
	thumbKey := "col/rec/thumbs_original.png/70x50_original.png"
	fsys, dir := thumbTestFS(t, sourceKey)

	g := newThumbGenerator(8, 5*time.Second)
	h := newControlledThumbGen(fsys, sourceKey, thumbKey, "70x50")

	const n = 5
	cancels, results, wg := runConcurrentWaits(t, g, thumbKey, n, h.generate)

	h.waitStarted(t, 1)
	waitUntilThumb(t, time.Second, func() bool {
		return g.waiterCount(thumbKey) == n
	}, "all waiters registered before cancel")

	// cancel only the first request
	cancels[0]()

	var errs = make([]error, n)

	select {
	case res := <-results:
		if res.index != 0 {
			t.Fatalf("expected canceled waiter index 0 to return first, got index %d", res.index)
		}
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("canceled request expected context.Canceled, got %v", res.err)
		}
		errs[res.index] = res.err
	case <-time.After(5 * time.Second):
		t.Fatal("canceled waiter did not return")
	}

	// the task must still be alive with the remaining waiters and the
	// generation must still be blocked (not canceled by the detach)
	if got := g.waiterCount(thumbKey); got != n-1 {
		t.Fatalf("expected %d remaining waiters, got %d", n-1, got)
	}
	if g.activeTasks() != 1 {
		t.Fatalf("expected the shared task to remain active, got %d tasks", g.activeTasks())
	}
	if calls := h.calls.Load(); calls != 1 {
		t.Fatalf("expected exactly 1 generation call while waiters remain, got %d", calls)
	}

	// let the shared generation finish
	close(h.release)

	wg.Wait()

	// collect the remaining n-1 results (index 0 was consumed above)
	for i := 1; i < n; i++ {
		select {
		case res := <-results:
			errs[res.index] = res.err
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for surviving waiter result #%d", i)
		}
	}

	for i := 1; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("surviving waiter %d expected success after first cancel, got %v", i, errs[i])
		}
	}

	if calls := h.calls.Load(); calls != 1 {
		t.Fatalf("expected generation to run once despite the first cancel, got %d calls", calls)
	}

	waitUntilThumb(t, time.Second, func() bool {
		return g.activeTasks() == 0
	}, "task registry drained")

	h.waitGensFinished(t)
	assertThumbIsValidPNG(t, fsys, thumbKey, 70, 50)
	assertNoThumbTempFiles(t, dir)
}

// TestThumbGeneratorAllWaitersCanceled verifies that when every waiting
// request is canceled the shared task is abandoned and torn down (its
// generation context is canceled, no goroutine/task is left behind and no
// half-finished file is written), and that a later request can retry.
func TestThumbGeneratorAllWaitersCanceled(t *testing.T) {
	t.Parallel()

	sourceKey := "col/rec/original.png"
	thumbKey := "col/rec/thumbs_original.png/90x90_original.png"
	fsys, dir := thumbTestFS(t, sourceKey)

	g := newThumbGenerator(4, 5*time.Second)
	h := newControlledThumbGen(fsys, sourceKey, thumbKey, "90x90")

	const n = 4
	cancels, results, wg := runConcurrentWaits(t, g, thumbKey, n, h.generate)

	h.waitStarted(t, 1)
	waitUntilThumb(t, time.Second, func() bool {
		return g.waiterCount(thumbKey) == n
	}, "all waiters registered before cancel")

	// cancel every request
	for _, cancel := range cancels {
		cancel()
	}

	errs := drainThumbResults(t, results, n)
	for i, err := range errs {
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiter %d expected context.Canceled, got %v", i, err)
		}
	}
	wg.Wait()

	// the abandoned task must be unregistered and its generation goroutine
	// must observe the cancellation and exit
	waitUntilThumb(t, 2*time.Second, func() bool {
		return g.activeTasks() == 0
	}, "abandoned task removed from registry")

	h.waitGensFinished(t)

	if calls := h.calls.Load(); calls != 1 {
		t.Fatalf("expected the aborted attempt to run exactly once, got %d calls", calls)
	}

	// no thumb target and no temp files may remain
	if _, err := fsys.Attributes(thumbKey); !errors.Is(err, filesystem.ErrNotFound) {
		t.Fatalf("expected no committed thumb after all-cancel, attributes err = %v", err)
	}
	assertNoThumbTempFiles(t, dir)

	// a subsequent request must be able to retry and succeed
	retryErr := g.Wait(context.Background(), thumbKey, func(ctx context.Context) error {
		return fsys.CreateThumb(sourceKey, thumbKey, "90x90")
	})
	if retryErr != nil {
		t.Fatalf("retry after all-cancel failed: %v", retryErr)
	}

	assertThumbIsValidPNG(t, fsys, thumbKey, 90, 90)
	assertNoThumbTempFiles(t, dir)

	waitUntilThumb(t, time.Second, func() bool {
		return g.activeTasks() == 0
	}, "retry task removed from registry")
}

// TestThumbGeneratorMaxWaitTimeout verifies the PB_THUMBS_MAX_WAIT budget:
// when all worker slots are occupied, a task that cannot acquire a slot
// within maxWait fails with DeadlineExceeded, is removed from the registry
// and can be retried once a slot is free.
func TestThumbGeneratorMaxWaitTimeout(t *testing.T) {
	t.Parallel()

	sourceKey := "col/rec/original.png"
	fsys, _ := thumbTestFS(t, sourceKey)

	// single worker and a very short max wait
	g := newThumbGenerator(1, 80*time.Millisecond)

	blockedKey := "key-blocked"
	blocked := newControlledThumbGen(fsys, sourceKey, "col/rec/thumbs_blocked/10x10.png", "10x10")

	blockedDone := make(chan error, 1)
	go func() {
		blockedDone <- g.Wait(context.Background(), blockedKey, blocked.generate)
	}()

	blocked.waitStarted(t, 1)
	// the blocked task holds the only semaphore slot
	waitUntilThumb(t, time.Second, func() bool {
		return blocked.active.Load() == 1
	}, "blocked generation acquired the worker slot")

	timeoutKey := "key-timeout"
	timeoutGen := newControlledThumbGen(fsys, sourceKey, "col/rec/thumbs_timeout/10x10.png", "10x10")
	timeoutErr := make(chan error, 1)
	go func() {
		timeoutErr <- g.Wait(context.Background(), timeoutKey, timeoutGen.generate)
	}()

	select {
	case err := <-timeoutErr:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded from max wait, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed-out task did not return within the test deadline")
	}

	// the timed-out task must not linger in the registry and its generator
	// must never have started (it never acquired a slot)
	waitUntilThumb(t, time.Second, func() bool {
		return g.activeTasks() == 1
	}, "only the blocked task remains registered")

	if calls := timeoutGen.calls.Load(); calls != 0 {
		t.Fatalf("timed-out task generator should not have run, calls=%d", calls)
	}

	// release the slot-holding generation
	close(blocked.release)

	select {
	case err := <-blockedDone:
		if err != nil {
			t.Fatalf("blocked task expected success, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("blocked task did not finish after release")
	}
	blocked.waitGensFinished(t)

	// now the timed-out key can be retried and succeeds
	retryErr := g.Wait(context.Background(), timeoutKey, func(ctx context.Context) error {
		return fsys.CreateThumb(sourceKey, "col/rec/thumbs_timeout/10x10.png", "10x10")
	})
	if retryErr != nil {
		t.Fatalf("retry after timeout failed: %v", retryErr)
	}

	waitUntilThumb(t, time.Second, func() bool {
		return g.activeTasks() == 0
	}, "all tasks drained")
}

// TestThumbGeneratorConcurrencyLimit verifies that distinct keys never run
// more generations concurrently than the configured worker count.
func TestThumbGeneratorConcurrencyLimit(t *testing.T) {
	t.Parallel()

	sourceKey := "col/rec/original.png"
	fsys, _ := thumbTestFS(t, sourceKey)

	const workers = 2
	const keys = 6

	g := newThumbGenerator(workers, 5*time.Second)

	var sharedMaxActive atomic.Int64
	var sharedActive atomic.Int64
	releaseAll := make(chan struct{})
	startedAll := make(chan struct{}, keys)
	var genWG sync.WaitGroup

	genForKey := func(key string) thumbGenFunc {
		return func(ctx context.Context) error {
			genWG.Add(1)
			defer genWG.Done()

			cur := sharedActive.Add(1)
			for {
				peak := sharedMaxActive.Load()
				if cur <= peak || sharedMaxActive.CompareAndSwap(peak, cur) {
					break
				}
			}
			defer sharedActive.Add(-1)

			select {
			case startedAll <- struct{}{}:
			default:
			}

			select {
			case <-releaseAll:
			case <-ctx.Done():
				return ctx.Err()
			}

			return fsys.CreateThumb(sourceKey, "col/rec/thumbs_"+key+"/50x50_"+key+".png", "50x50")
		}
	}

	results := make(chan thumbCallResult, keys)
	var wg sync.WaitGroup
	for i := 0; i < keys; i++ {
		key := "key-" + strings.Repeat("x", i+1)
		wg.Add(1)
		go func(i int, key string) {
			defer wg.Done()
			results <- thumbCallResult{index: i, err: g.Wait(context.Background(), key, genForKey(key))}
		}(i, key)
	}

	// wait until exactly `workers` generations are running and blocked
	waitUntilThumb(t, 2*time.Second, func() bool {
		return sharedMaxActive.Load() == workers && sharedActive.Load() == workers
	}, "worker concurrency saturated")

	for i := 0; i < workers; i++ {
		select {
		case <-startedAll:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for started generation %d", i)
		}
	}

	// give the queued tasks a moment to register their waiters/tasks
	time.Sleep(50 * time.Millisecond)

	close(releaseAll)
	wg.Wait()

	for i := 0; i < keys; i++ {
		select {
		case res := <-results:
			if res.err != nil {
				t.Fatalf("key %d expected success, got %v", res.index, res.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for result %d", i)
		}
	}

	if peak := sharedMaxActive.Load(); peak > workers {
		t.Fatalf("peak concurrent generations = %d, max allowed %d", peak, workers)
	}

	done := make(chan struct{})
	go func() { genWG.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("generation goroutines did not exit")
	}

	waitUntilThumb(t, time.Second, func() bool {
		return g.activeTasks() == 0
	}, "all tasks drained")
}

// TestThumbGeneratorFailurePropagatesAndRetries verifies that a failed
// shared generation is reported to all current waiters, removes the task so
// that a retry starts a fresh attempt, and the retry can succeed.
func TestThumbGeneratorFailurePropagatesAndRetries(t *testing.T) {
	t.Parallel()

	sourceKey := "col/rec/original.png"
	thumbKey := "col/rec/thumbs_original.png/50x50_original.png"
	fsys, dir := thumbTestFS(t, sourceKey)

	g := newThumbGenerator(4, 5*time.Second)
	h := newControlledThumbGen(fsys, sourceKey, thumbKey, "50x50")
	// the first attempt fails; the block barrier ensures all waiters are
	// registered on the same task before the attempt finishes
	h.fail.Store(true)

	const n = 5
	_, results, wg := runConcurrentWaits(t, g, thumbKey, n, h.generate)

	h.waitStarted(t, 1)
	waitUntilThumb(t, time.Second, func() bool {
		return g.waiterCount(thumbKey) == n
	}, "all waiters registered before the failing attempt finishes")

	// release the blocked generation; it now returns the injected failure
	close(h.release)

	wg.Wait()
	errs := drainThumbResults(t, results, n)

	for i, err := range errs {
		if err == nil || !strings.Contains(err.Error(), "controlled thumb generation failure") {
			t.Fatalf("waiter %d expected shared failure, got %v", i, err)
		}
	}

	if calls := h.calls.Load(); calls != 1 {
		t.Fatalf("failed attempt should run once for all waiters, got %d calls", calls)
	}

	waitUntilThumb(t, time.Second, func() bool {
		return g.activeTasks() == 0
	}, "failed task removed from registry")
	h.waitGensFinished(t)

	// retry: the barrier channel is already closed (so the harness does not
	// block again) and the failure injection is switched off; the fresh task
	// runs the real filesystem generation and succeeds
	h.fail.Store(false)

	if err := g.Wait(context.Background(), thumbKey, h.generate); err != nil {
		t.Fatalf("retry after failure failed: %v", err)
	}

	if calls := h.calls.Load(); calls != 2 {
		t.Fatalf("retry should start a second attempt, got calls=%d", calls)
	}

	assertThumbIsValidPNG(t, fsys, thumbKey, 50, 50)
	assertNoThumbTempFiles(t, dir)
}

// TestThumbGeneratorPanicRecovered verifies that a panicking generation is
// turned into a task error for the waiters, the slot and registry are
// released, and a subsequent request can retry successfully.
func TestThumbGeneratorPanicRecovered(t *testing.T) {
	t.Parallel()

	sourceKey := "col/rec/original.png"
	thumbKey := "col/rec/thumbs_original.png/50x50_original.png"
	fsys, dir := thumbTestFS(t, sourceKey)

	g := newThumbGenerator(2, 5*time.Second)

	var attempts atomic.Int32
	gen := func(ctx context.Context) error {
		if attempts.Add(1) == 1 {
			panic("boom in thumbnail generation")
		}
		return fsys.CreateThumb(sourceKey, thumbKey, "50x50")
	}

	err := g.Wait(context.Background(), thumbKey, gen)
	if err == nil || !strings.Contains(err.Error(), "panicked") || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("expected recovered panic error, got %v", err)
	}

	waitUntilThumb(t, time.Second, func() bool {
		return g.activeTasks() == 0
	}, "panic task removed from registry")

	// the semaphore slot must have been released: a new task with a single
	// worker-style coordinator configuration is not needed here because the
	// retry below acquires the same weighted semaphore and must succeed.
	retryErr := g.Wait(context.Background(), thumbKey, gen)
	if retryErr != nil {
		t.Fatalf("retry after panic failed: %v", retryErr)
	}

	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected 2 generation attempts after panic+retry, got %d", got)
	}

	assertThumbIsValidPNG(t, fsys, thumbKey, 50, 50)
	assertNoThumbTempFiles(t, dir)
}

// ---------------------------------------------------------------------------
// fileApi.createThumb integration with a real controllable filesystem
// ---------------------------------------------------------------------------

// newTestFileApiWithLocalFS builds a fileApi whose shared generation tasks
// use a fresh local filesystem rooted at dir.
func newTestFileApiWithLocalFS(t *testing.T, dir string) *fileApi {
	t.Helper()

	return &fileApi{
		thumbGen: newThumbGenerator(4, 5*time.Second),
		newFilesystem: func() (*filesystem.System, error) {
			return filesystem.NewLocal(dir)
		},
	}
}

// TestFileApiCreateThumbSuccess exercises the full production method
// (coordinator + per-task filesystem + CreateThumb) against a real local
// filesystem.
func TestFileApiCreateThumbSuccess(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	seedFS, err := filesystem.NewLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer seedFS.Close()

	originalKey := "col/rec/photo.png"
	thumbKey := "col/rec/thumbs_photo.png/64x48_photo.png"

	if err := seedFS.Upload(thumbTestImagePNG(t, 300, 200), originalKey); err != nil {
		t.Fatal(err)
	}

	api := newTestFileApiWithLocalFS(t, dir)

	if err := api.createThumb(context.Background(), originalKey, thumbKey, "64x48"); err != nil {
		t.Fatalf("createThumb failed: %v", err)
	}

	assertThumbIsValidPNG(t, seedFS, thumbKey, 64, 48)
	assertNoThumbTempFiles(t, dir)
}

// TestFileApiCreateThumbFailureCleanupAndRetry verifies that a generation
// failure leaves no thumb artifact behind and that replacing the broken
// source with a valid image allows a subsequent retry to succeed.
func TestFileApiCreateThumbFailureCleanupAndRetry(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	seedFS, err := filesystem.NewLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer seedFS.Close()

	originalKey := "col/rec/broken.png"
	thumbKey := "col/rec/thumbs_broken.png/50x50_broken.png"

	// seed a corrupt "image"
	if err := seedFS.Upload([]byte("this is definitely not an image"), originalKey); err != nil {
		t.Fatal(err)
	}

	api := newTestFileApiWithLocalFS(t, dir)

	if err := api.createThumb(context.Background(), originalKey, thumbKey, "50x50"); err == nil {
		t.Fatal("expected createThumb to fail for a corrupt source")
	}

	// no half-finished thumb target or temp files may remain
	if _, err := seedFS.Attributes(thumbKey); !errors.Is(err, filesystem.ErrNotFound) {
		t.Fatalf("expected failed thumb target to be cleaned up, attributes err = %v", err)
	}
	assertNoThumbTempFiles(t, dir)

	// repair the source (controllable filesystem) and retry
	if err := seedFS.Upload(thumbTestImagePNG(t, 100, 100), originalKey); err != nil {
		t.Fatal(err)
	}

	if err := api.createThumb(context.Background(), originalKey, thumbKey, "50x50"); err != nil {
		t.Fatalf("retry after repairing source failed: %v", err)
	}

	assertThumbIsValidPNG(t, seedFS, thumbKey, 50, 50)
	assertNoThumbTempFiles(t, dir)
}
