package apis_test

import (
	"bytes"
	"context"
	"image"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tests"
)

const (
	thumbHTTPCollectionID = "wsmn24bux7wo113"
	thumbHTTPRecordID     = "al1h9ijdeojtsjy"
	thumbHTTPFileName     = "300_Jsjq7RdBgA.png"
)

// setupThumbHTTPTestApp creates a TestApp with the demo1 file_one field
// extended with the requested extra thumb size and returns the app plus a
// single shared router mux (the same way the production server builds one
// router for all requests).
func setupThumbHTTPTestApp(t *testing.T, thumbSize string) (*tests.TestApp, http.Handler) {
	t.Helper()

	app, err := tests.NewTestApp()
	if err != nil {
		t.Fatalf("failed to create test app: %v", err)
	}
	t.Cleanup(app.Cleanup)

	demo1, err := app.FindCollectionByNameOrId("demo1")
	if err != nil {
		t.Fatalf("failed to find demo1 collection: %v", err)
	}

	fileField := demo1.Fields.GetByName("file_one").(*core.FileField)
	fileField.Protected = false
	fileField.MaxSelect = 1
	fileField.MaxSize = 999999
	fileField.Thumbs = append(fileField.Thumbs, thumbSize)
	demo1.Fields.Add(fileField)

	if err := app.Save(demo1); err != nil {
		t.Fatalf("failed to save demo1 collection: %v", err)
	}

	pbRouter, err := apis.NewRouter(app)
	if err != nil {
		t.Fatalf("failed to create router: %v", err)
	}

	mux, err := pbRouter.BuildMux()
	if err != nil {
		t.Fatalf("failed to build mux: %v", err)
	}

	return app, mux
}

func thumbHTTPURL(serverURL, thumbSize string) string {
	return serverURL + "/api/files/" + thumbHTTPCollectionID + "/" + thumbHTTPRecordID + "/" + thumbHTTPFileName + "?thumb=" + thumbSize
}

// readPNGConfig decodes only the header of the given bytes.
func readPNGConfig(t *testing.T, body []byte) image.Config {
	t.Helper()

	cfg, _, err := image.DecodeConfig(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("response body is not a valid image: %v", err)
	}

	return cfg
}

// assertNoLeftoverTempFiles walks the app storage dir and fails if any
// fileblob *.tmp files were left behind by aborted generations.
func assertNoLeftoverTempFiles(t *testing.T, app *tests.TestApp) {
	t.Helper()

	root := filepath.Join(app.DataDir(), "storage")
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
		t.Fatalf("failed to walk storage dir %q: %v", root, err)
	}

	if len(leftovers) > 0 {
		t.Fatalf("found leftover temporary thumb files: %v", leftovers)
	}
}

type thumbHTTPResult struct {
	index  int
	status int
	body   []byte
	err    error
}

// TestFileDownloadThumbSharedConcurrentRequests fires many concurrent
// requests for the same not-yet-generated thumb through ONE shared router
// (and a real HTTP server). Every request must receive the generated thumb
// with identical bytes, proving the shared generation/wait flow is wired
// end-to-end and deduplicated.
func TestFileDownloadThumbSharedConcurrentRequests(t *testing.T) {
	t.Parallel()

	const thumbSize = "137x137"

	app, mux := setupThumbHTTPTestApp(t, thumbSize)

	server := httptest.NewServer(mux)
	defer server.Close()

	const n = 8
	url := thumbHTTPURL(server.URL, thumbSize)

	client := &http.Client{Timeout: 30 * time.Second}

	var wg sync.WaitGroup
	results := make(chan thumbHTTPResult, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()

			resp, err := client.Get(url)
			if err != nil {
				results <- thumbHTTPResult{index: i, err: err}
				return
			}
			defer resp.Body.Close()

			body, err := io.ReadAll(resp.Body)
			if err != nil {
				results <- thumbHTTPResult{index: i, status: resp.StatusCode, err: err}
				return
			}

			results <- thumbHTTPResult{index: i, status: resp.StatusCode, body: body}
		}(i)
	}

	wg.Wait()
	close(results)

	var referenceBody []byte
	for res := range results {
		if res.err != nil {
			t.Fatalf("request %d failed: %v", res.index, res.err)
		}
		if res.status != http.StatusOK {
			t.Fatalf("request %d expected status 200, got %d (body prefix %.100q)", res.index, res.status, res.body)
		}
		if !bytes.HasPrefix(res.body, []byte("\x89PNG\r\n\x1a\n")) {
			t.Fatalf("request %d expected a PNG thumb, got %d bytes with prefix %q", res.index, len(res.body), res.body[:min(64, len(res.body))])
		}

		cfg := readPNGConfig(t, res.body)
		if cfg.Width != 137 || cfg.Height != 137 {
			t.Fatalf("request %d thumb dimensions = %dx%d, want 137x137", res.index, cfg.Width, cfg.Height)
		}

		if referenceBody == nil {
			referenceBody = res.body
		} else if !bytes.Equal(referenceBody, res.body) {
			t.Fatalf("request %d returned thumb bytes different from the first response", res.index)
		}
	}

	// the thumb must be persisted exactly once at the expected key
	fsys, err := app.NewFilesystem()
	if err != nil {
		t.Fatal(err)
	}
	defer fsys.Close()

	thumbKey := thumbHTTPCollectionID + "/" + thumbHTTPRecordID +
		"/thumbs_" + thumbHTTPFileName + "/" + thumbSize + "_" + thumbHTTPFileName
	if exists, err := fsys.Exists(thumbKey); err != nil || !exists {
		t.Fatalf("expected persisted thumb %q (exists=%v, err=%v)", thumbKey, exists, err)
	}

	assertNoLeftoverTempFiles(t, app)
}

// TestFileDownloadThumbFirstClientCanceled keeps several requests online
// while the first client cancels its request mid-flight. The surviving
// requests must still receive the successfully generated thumb (the shared
// task is not bound to the first request's context).
//
// The deterministic cancellation semantics are covered in
// TestThumbGeneratorFirstWaiterCanceled; this test verifies the behavior
// through the real HTTP stack with real client disconnects.
func TestFileDownloadThumbFirstClientCanceled(t *testing.T) {
	t.Parallel()

	// a relatively large output makes the shared generation window wide
	// enough for the cancel to land while the task is in flight
	const thumbSize = "2400x2400"

	app, mux := setupThumbHTTPTestApp(t, thumbSize)

	server := httptest.NewServer(mux)
	defer server.Close()

	const n = 6
	url := thumbHTTPURL(server.URL, thumbSize)

	client := &http.Client{Timeout: 60 * time.Second}

	firstCtx, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()

	var wg sync.WaitGroup
	results := make(chan thumbHTTPResult, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()

			ctx := context.Background()
			if i == 0 {
				ctx = firstCtx
			}

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if err != nil {
				results <- thumbHTTPResult{index: i, err: err}
				return
			}

			resp, err := client.Do(req)
			if err != nil {
				// the first request is expected to be canceled; record it
				// but don't fail the test on its outcome
				results <- thumbHTTPResult{index: i, err: err}
				return
			}
			defer resp.Body.Close()

			body, err := io.ReadAll(resp.Body)
			if err != nil {
				results <- thumbHTTPResult{index: i, status: resp.StatusCode, err: err}
				return
			}

			results <- thumbHTTPResult{index: i, status: resp.StatusCode, body: body}
		}(i)
	}

	// let the first request reach the server and join the shared task,
	// then disconnect it
	time.Sleep(150 * time.Millisecond)
	cancelFirst()

	wg.Wait()
	close(results)

	var survivors int
	for res := range results {
		if res.index == 0 {
			// The canceled first request may either return a cancellation
			// error or a complete response if generation finished first;
			// both are acceptable.
			continue
		}

		survivors++

		if res.err != nil {
			t.Fatalf("surviving request %d failed after first client canceled: %v", res.index, res.err)
		}
		if res.status != http.StatusOK {
			t.Fatalf("surviving request %d expected 200, got %d", res.index, res.status)
		}
		if !bytes.HasPrefix(res.body, []byte("\x89PNG\r\n\x1a\n")) {
			t.Fatalf("surviving request %d expected a PNG thumb, got %q", res.index, res.body[:min(64, len(res.body))])
		}

		cfg := readPNGConfig(t, res.body)
		if cfg.Width != 2400 || cfg.Height != 2400 {
			t.Fatalf("surviving request %d thumb dimensions = %dx%d, want 2400x2400", res.index, cfg.Width, cfg.Height)
		}
	}

	if survivors != n-1 {
		t.Fatalf("expected %d surviving results, got %d", n-1, survivors)
	}

	// the shared generation must have produced the thumb for the waiters
	fsys, err := app.NewFilesystem()
	if err != nil {
		t.Fatal(err)
	}
	defer fsys.Close()

	thumbKey := thumbHTTPCollectionID + "/" + thumbHTTPRecordID +
		"/thumbs_" + thumbHTTPFileName + "/" + thumbSize + "_" + thumbHTTPFileName
	if exists, err := fsys.Exists(thumbKey); err != nil || !exists {
		t.Fatalf("expected persisted thumb %q (exists=%v, err=%v)", thumbKey, exists, err)
	}

	assertNoLeftoverTempFiles(t, app)
}
