package apis_test

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tests"
	"github.com/pocketbase/pocketbase/tools/archive"
	"github.com/pocketbase/pocketbase/tools/hook"
)

// acceptanceSuperuserToken is the same seeded superuser JWT used by the
// other backup API scenarios (valid for the cloned tests/data fixture).
const acceptanceSuperuserToken = "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6InN5d2JoZWNuaDQ2cmhtMCIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoicGJjXzMxNDI2MzU4MjMiLCJleHAiOjI1MjQ2MDQ0NjEsInJlZnJlc2hhYmxlIjp0cnVlfQ.UXgO3j-0BumcugrFjbd7j0M4MQvbrLggLlcu_YNGjoY"

// -------------------------------------------------------------------
// Fixture builders
// -------------------------------------------------------------------

type acceptanceZipEntry struct {
	name      string
	content   []byte
	store     bool
	forgeSize uint32 // patch the central directory uncompressed size (zip bomb metadata)
}

// buildAcceptanceZip builds an in-memory zip from the provided entries.
func buildAcceptanceZip(t *testing.T, entries []acceptanceZipEntry) []byte {
	t.Helper()

	buf := new(bytes.Buffer)
	zw := zip.NewWriter(buf)

	for _, e := range entries {
		h := &zip.FileHeader{Name: e.name}
		if e.store {
			h.Method = zip.Store
		} else {
			h.Method = zip.Deflate
		}

		w, err := zw.CreateHeader(h)
		if err != nil {
			t.Fatalf("CreateHeader(%q): %v", e.name, err)
		}
		if len(e.content) > 0 {
			if _, err := w.Write(e.content); err != nil {
				t.Fatalf("write %q: %v", e.name, err)
			}
		}
	}

	if err := zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}

	raw := buf.Bytes()
	for _, e := range entries {
		if e.forgeSize == 0 {
			continue
		}
		raw = patchAcceptanceCentralSize(t, raw, e.name, e.forgeSize)
	}

	return raw
}

// patchAcceptanceCentralSize rewrites the 32-bit uncompressed size field of
// the central directory record for name, simulating forged zip metadata.
func patchAcceptanceCentralSize(t *testing.T, raw []byte, name string, size uint32) []byte {
	t.Helper()

	sig := []byte{0x50, 0x4b, 0x01, 0x02}
	idx := -1
	for i := 0; i+46 <= len(raw); i++ {
		if !bytes.Equal(raw[i:i+4], sig) {
			continue
		}
		nameLen := int(uint16(raw[i+28]) | uint16(raw[i+29])<<8)
		if string(raw[i+46:i+46+nameLen]) == name {
			idx = i
			break
		}
	}
	if idx < 0 {
		t.Fatalf("central directory record for %q not found", name)
	}

	out := append([]byte(nil), raw...)
	out[idx+24] = byte(size)
	out[idx+25] = byte(size >> 8)
	out[idx+26] = byte(size >> 16)
	out[idx+27] = byte(size >> 24)
	return out
}

func acceptanceSQLiteDB(size int) []byte {
	payload := make([]byte, size)
	copy(payload, archive.SQLiteHeader)
	return payload
}

// acceptanceValidBackupZip builds a structurally valid backup-like archive
// with a SQLite-header data.db and a unique restore marker.
func acceptanceValidBackupZip(t *testing.T, dataDB []byte) []byte {
	t.Helper()

	if len(dataDB) == 0 {
		dataDB = acceptanceSQLiteDB(8192)
	}

	return buildAcceptanceZip(t, []acceptanceZipEntry{
		{name: "data.db", content: dataDB},
		{name: "auxiliary.db", content: acceptanceSQLiteDB(4096)},
		{name: ".gitignore", content: []byte("*.db-shm\n*.db-wal\n")},
		{name: "storage/acceptance/ok.txt", content: []byte("storage payload\n")},
		{name: "acceptance-marker.txt", content: []byte("acceptance-restore-marker-" + "unique\n")},
	})
}

func acceptanceMultipart(t *testing.T, filename string, zipBytes []byte) (*bytes.Buffer, string) {
	t.Helper()

	body := new(bytes.Buffer)
	mw := multipart.NewWriter(body)

	fw, err := mw.CreateFormFile("file", filename)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write(zipBytes); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}

	return body, mw.FormDataContentType()
}

func acceptanceUploadRequest(t *testing.T, mux http.Handler, filename string, zipBytes []byte) *httptest.ResponseRecorder {
	t.Helper()

	body, contentType := acceptanceMultipart(t, filename, zipBytes)
	req := httptest.NewRequest(http.MethodPost, "/api/backups/upload", body)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Authorization", acceptanceSuperuserToken)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func acceptanceBackupKeys(t *testing.T, app *tests.TestApp) []string {
	t.Helper()

	fsys, err := app.NewBackupsFilesystem()
	if err != nil {
		t.Fatal(err)
	}
	defer fsys.Close()

	objs, err := fsys.List("")
	if err != nil {
		t.Fatal(err)
	}

	keys := make([]string, 0, len(objs))
	for _, obj := range objs {
		keys = append(keys, obj.Key)
	}
	return keys
}

func acceptanceAssertKeyAbsent(t *testing.T, app *tests.TestApp, key string) {
	t.Helper()

	for _, k := range acceptanceBackupKeys(t, app) {
		if k == key {
			t.Fatalf("rejected backup %q was left listable", key)
		}
	}

	localPath := filepath.Join(app.DataDir(), core.LocalBackupsDirName, key)
	if _, err := os.Stat(localPath); err == nil {
		t.Fatalf("rejected backup %q was persisted on disk", key)
	}
}

// acceptanceBlockRestart prevents RestoreBackup from execve'ing the test
// binary when it reaches the app restart step. The directory swap (the
// actual restore) still runs for real.
func acceptanceBlockRestart(t *testing.T, app *tests.TestApp) {
	t.Helper()

	app.OnTerminate().Bind(&hook.Handler[*core.TerminateEvent]{
		Id: "acceptanceBlockRestart",
		Func: func(e *core.TerminateEvent) error {
			if e.IsRestart {
				return nil // swallow the process restart
			}
			return e.Next()
		},
	})
}

// -------------------------------------------------------------------
// Local filesystem acceptance
// -------------------------------------------------------------------

func TestBackupUploadArchiveAcceptance(t *testing.T) {
	t.Parallel()

	app, err := tests.NewTestApp()
	if err != nil {
		t.Fatal(err)
	}
	defer app.Cleanup()

	router, err := apis.NewRouter(app)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := router.BuildMux()
	if err != nil {
		t.Fatal(err)
	}

	acceptanceBlockRestart(t, app)

	// seed an existing backup object that must never be overwritten
	const protectedKey = "protected.zip"
	const protectedContent = "ORIGINAL-PROTECTED-BACKUP-CONTENT"
	fsys, err := app.NewBackupsFilesystem()
	if err != nil {
		t.Fatal(err)
	}
	if err := fsys.Upload([]byte(protectedContent), protectedKey); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Close(); err != nil {
		t.Fatal(err)
	}

	// a real SQLite data.db from the cloned seeded test data
	realDataDB, err := os.ReadFile(filepath.Join(app.DataDir(), "data.db"))
	if err != nil {
		t.Fatal(err)
	}

	validZip := acceptanceValidBackupZip(t, realDataDB)

	// truncated package: valid archive cut in half (central directory/EOCD gone)
	truncatedZip := append([]byte(nil), validZip[:len(validZip)/2]...)

	// ZIP bomb metadata: tiny payload but central directory claims 3 GiB
	bombMetaZip := buildAcceptanceZip(t, []acceptanceZipEntry{
		{name: "data.db", content: acceptanceSQLiteDB(64), store: true, forgeSize: 3 << 30},
	})

	// absolute path entry alongside an otherwise valid data.db
	absPathZip := buildAcceptanceZip(t, []acceptanceZipEntry{
		{name: "data.db", content: acceptanceSQLiteDB(256)},
		{name: "/tmp/pb-acceptance-abs/evil.txt", content: []byte("evil")},
	})

	// parent-directory traversal entry
	traversalZip := buildAcceptanceZip(t, []acceptanceZipEntry{
		{name: "data.db", content: acceptanceSQLiteDB(256)},
		{name: "../pb-acceptance-traversal/evil.txt", content: []byte("evil")},
	})

	// missing required database
	missingDBZip := buildAcceptanceZip(t, []acceptanceZipEntry{
		{name: "auxiliary.db", content: acceptanceSQLiteDB(256)},
		{name: "storage/x.txt", content: []byte("x")},
	})

	// structurally valid zip but data.db is not a SQLite database
	corruptDBZip := buildAcceptanceZip(t, []acceptanceZipEntry{
		{name: "data.db", content: []byte("this is not a sqlite database")},
	})

	// more entries than the production limit
	manyEntries := make([]acceptanceZipEntry, 0, archive.DefaultMaxBackupEntries+2)
	manyEntries = append(manyEntries, acceptanceZipEntry{name: "data.db", content: acceptanceSQLiteDB(64), store: true})
	for i := 0; i < archive.DefaultMaxBackupEntries+1; i++ {
		manyEntries = append(manyEntries, acceptanceZipEntry{
			name:    fmt.Sprintf("entries/e%06d.txt", i),
			content: []byte("x"),
			store:   true,
		})
	}
	manyEntriesZip := buildAcceptanceZip(t, manyEntries)

	cases := []struct {
		name        string
		filename    string
		zipBytes    []byte
		wantStatus  int
		wantCode    string
		absentKey   string
		keepContent bool // the protected.zip content must remain untouched
	}{
		{
			name:       "normal valid package is accepted",
			filename:   "acceptance-valid.zip",
			zipBytes:   validZip,
			wantStatus: http.StatusNoContent,
		},
		{
			name:       "truncated package is rejected",
			filename:   "acceptance-truncated.zip",
			zipBytes:   truncatedZip,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_backup_archive_invalid",
			absentKey:  "acceptance-truncated.zip",
		},
		{
			name:       "zip bomb metadata is rejected",
			filename:   "acceptance-bomb-meta.zip",
			zipBytes:   bombMetaZip,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_backup_archive_invalid",
			absentKey:  "acceptance-bomb-meta.zip",
		},
		{
			name:       "absolute path entry is rejected",
			filename:   "acceptance-abs-path.zip",
			zipBytes:   absPathZip,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_backup_archive_invalid",
			absentKey:  "acceptance-abs-path.zip",
		},
		{
			name:       "parent traversal path entry is rejected",
			filename:   "acceptance-traversal.zip",
			zipBytes:   traversalZip,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_backup_archive_invalid",
			absentKey:  "acceptance-traversal.zip",
		},
		{
			name:       "missing data.db is rejected",
			filename:   "acceptance-missing-db.zip",
			zipBytes:   missingDBZip,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_backup_archive_invalid",
			absentKey:  "acceptance-missing-db.zip",
		},
		{
			name:       "corrupt data.db is rejected",
			filename:   "acceptance-corrupt-db.zip",
			zipBytes:   corruptDBZip,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_backup_archive_invalid",
			absentKey:  "acceptance-corrupt-db.zip",
		},
		{
			name:       "too many entries are rejected",
			filename:   "acceptance-too-many.zip",
			zipBytes:   manyEntriesZip,
			wantStatus: http.StatusBadRequest,
			wantCode:   "validation_backup_archive_invalid",
			absentKey:  "acceptance-too-many.zip",
		},
		{
			name:        "invalid archive cannot overwrite an existing object",
			filename:    protectedKey,
			zipBytes:    bombMetaZip,
			wantStatus:  http.StatusBadRequest,
			wantCode:    "validation_backup_archive_invalid",
			keepContent: true,
		},
		{
			name:        "valid archive cannot overwrite an existing object",
			filename:    protectedKey,
			zipBytes:    validZip,
			wantStatus:  http.StatusBadRequest,
			wantCode:    "validation_backup_name_exists",
			keepContent: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := acceptanceUploadRequest(t, mux, tc.filename, tc.zipBytes)

			if rec.Code != tc.wantStatus {
				t.Fatalf("expected status %d, got %d; body: %s", tc.wantStatus, rec.Code, rec.Body.String())
			}

			if tc.wantCode != "" && !strings.Contains(rec.Body.String(), tc.wantCode) {
				t.Fatalf("expected response to contain %q; body: %s", tc.wantCode, rec.Body.String())
			}

			if tc.absentKey != "" {
				acceptanceAssertKeyAbsent(t, app, tc.absentKey)
			}

			if tc.keepContent {
				raw, err := os.ReadFile(filepath.Join(app.DataDir(), core.LocalBackupsDirName, protectedKey))
				if err != nil {
					t.Fatalf("existing protected backup is missing: %v", err)
				}
				if string(raw) != protectedContent {
					t.Fatalf("existing backup was overwritten:\nwant %q\ngot  %q", protectedContent, string(raw))
				}
			}
		})
	}

	// the accepted package is listed and stored byte-for-byte
	keys := acceptanceBackupKeys(t, app)
	found := false
	for _, k := range keys {
		if k == "acceptance-valid.zip" {
			found = true
		}
	}
	if !found {
		t.Fatalf("accepted backup not listed; keys: %v", keys)
	}

	stored, err := os.ReadFile(filepath.Join(app.DataDir(), core.LocalBackupsDirName, "acceptance-valid.zip"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored, validZip) {
		t.Fatal("stored backup bytes differ from the uploaded archive")
	}

	// the accepted upload must be restorable through the real RestoreBackup flow
	if err := app.RestoreBackup(context.Background(), "acceptance-valid.zip"); err != nil {
		t.Fatalf("RestoreBackup failed for validated upload: %v", err)
	}

	markerPath := filepath.Join(app.DataDir(), "acceptance-marker.txt")
	marker, err := os.ReadFile(markerPath)
	if err != nil {
		t.Fatalf("restore did not place the archive marker in pb_data: %v", err)
	}
	if !strings.Contains(string(marker), "acceptance-restore-marker") {
		t.Fatalf("unexpected marker content: %q", marker)
	}

	restoredDB, err := os.ReadFile(filepath.Join(app.DataDir(), "data.db"))
	if err != nil {
		t.Fatalf("restored data.db missing: %v", err)
	}
	if !bytes.HasPrefix(restoredDB, archive.SQLiteHeader) {
		t.Fatal("restored data.db does not have the SQLite header")
	}

	if _, err := os.Stat(filepath.Join(app.DataDir(), "storage", "acceptance", "ok.txt")); err != nil {
		t.Fatalf("restored storage entry missing: %v", err)
	}
}

// -------------------------------------------------------------------
// S3 (fake endpoint) acceptance
// -------------------------------------------------------------------

type fakeS3Server struct {
	server   *httptest.Server
	mu       sync.Mutex
	objects  map[string][]byte
	requests []string
}

func newFakeS3Server(t *testing.T) *fakeS3Server {
	t.Helper()

	s := &fakeS3Server{objects: map[string][]byte{}}
	s.server = httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(s.server.Close)
	return s
}

func (s *fakeS3Server) url() string { return s.server.URL }

func (s *fakeS3Server) object(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.objects[key]
	return b, ok
}

func (s *fakeS3Server) handle(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests = append(s.requests, r.Method+" "+r.URL.RequestURI())
	s.mu.Unlock()

	// path style: /<bucket>/<key...>
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.SplitN(trimmed, "/", 2)
	if len(parts) != 2 || parts[0] == "" {
		// bucket-level operations (eg. ListObjects) -> empty result
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></ListBucketResult>`)
		return
	}
	key := parts[1]

	switch r.Method {
	case http.MethodHead:
		s.mu.Lock()
		data, ok := s.objects[key]
		s.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		s.writeETag(w, data)
		w.WriteHeader(http.StatusOK)

	case http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		s.mu.Lock()
		s.objects[key] = data
		s.mu.Unlock()
		w.Header().Set("Content-Length", "0")
		s.writeETag(w, data)
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		s.mu.Lock()
		data, ok := s.objects[key]
		s.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.Header().Set("Content-Type", "application/zip")
		s.writeETag(w, data)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)

	case http.MethodDelete:
		s.mu.Lock()
		delete(s.objects, key)
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *fakeS3Server) writeETag(w http.ResponseWriter, data []byte) {
	sum := md5.Sum(data)
	w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
}

func TestBackupUploadArchiveAcceptanceS3(t *testing.T) {
	// not parallel: it mutates the app settings and drives a local fake S3 server
	fakeS3 := newFakeS3Server(t)

	app, err := tests.NewTestApp()
	if err != nil {
		t.Fatal(err)
	}
	defer app.Cleanup()

	// point the backups filesystem at the fake S3 endpoint.
	// NB: Backups.S3 is a value field, so mutate it through the settings
	// pointer (a local copy would not be seen by NewBackupsFilesystem).
	s3cfg := &app.Settings().Backups.S3
	s3cfg.Enabled = true
	s3cfg.Bucket = "pb-backups"
	s3cfg.Region = "us-east-1"
	s3cfg.Endpoint = fakeS3.url()
	s3cfg.AccessKey = "test-access-key"
	s3cfg.Secret = "test-secret-key"
	s3cfg.ForcePathStyle = true

	router, err := apis.NewRouter(app)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := router.BuildMux()
	if err != nil {
		t.Fatal(err)
	}

	acceptanceBlockRestart(t, app)

	validZip := acceptanceValidBackupZip(t, nil)
	bombZip := buildAcceptanceZip(t, []acceptanceZipEntry{
		{name: "data.db", content: acceptanceSQLiteDB(64), store: true, forgeSize: 3 << 30},
	})

	// seed an existing S3 object to verify failed validation never overwrites it
	const protectedKey = "protected-s3.zip"
	const protectedContent = "ORIGINAL-S3-PROTECTED-CONTENT"
	fakeS3.mu.Lock()
	fakeS3.objects[protectedKey] = []byte(protectedContent)
	fakeS3.mu.Unlock()

	// invalid bomb upload to a new key -> 400 and no S3 object
	rec := acceptanceUploadRequest(t, mux, "acceptance-s3-bomb.zip", bombZip)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "validation_backup_archive_invalid") {
		t.Fatalf("expected 400 archive validation error, got %d: %s", rec.Code, rec.Body.String())
	}
	if _, ok := fakeS3.object("acceptance-s3-bomb.zip"); ok {
		t.Fatal("rejected bomb archive was uploaded to S3")
	}

	// invalid upload using an existing key -> must not overwrite the S3 object
	rec = acceptanceUploadRequest(t, mux, protectedKey, bombZip)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid upload over existing key, got %d: %s", rec.Code, rec.Body.String())
	}
	if got, _ := fakeS3.object(protectedKey); string(got) != protectedContent {
		t.Fatalf("existing S3 object was overwritten: %q", string(got))
	}

	// valid upload -> 204 and the exact bytes land in S3
	rec = acceptanceUploadRequest(t, mux, "acceptance-s3-valid.zip", validZip)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("expected 204 for valid S3 upload, got %d: %s", rec.Code, rec.Body.String())
	}
	stored, ok := fakeS3.object("acceptance-s3-valid.zip")
	if !ok {
		fakeS3.mu.Lock()
		keys := make([]string, 0, len(fakeS3.objects))
		for k := range fakeS3.objects {
			keys = append(keys, k)
		}
		reqs := append([]string(nil), fakeS3.requests...)
		fakeS3.mu.Unlock()
		t.Fatalf("valid backup was not stored in S3; object keys=%v; requests=%v", keys, reqs)
	}
	if !bytes.Equal(stored, validZip) {
		t.Fatal("S3 stored bytes differ from the uploaded archive")
	}

	// the S3-stored backup must restore through the S3 branch of RestoreBackup
	if err := app.RestoreBackup(context.Background(), "acceptance-s3-valid.zip"); err != nil {
		t.Fatalf("RestoreBackup (S3) failed for validated upload: %v", err)
	}

	markerPath := filepath.Join(app.DataDir(), "acceptance-marker.txt")
	if _, err := os.Stat(markerPath); err != nil {
		t.Fatalf("S3 restore did not place the archive marker: %v", err)
	}
	restoredDB, err := os.ReadFile(filepath.Join(app.DataDir(), "data.db"))
	if err != nil {
		t.Fatalf("restored data.db missing: %v", err)
	}
	if !bytes.HasPrefix(restoredDB, archive.SQLiteHeader) {
		t.Fatal("S3-restored data.db does not have the SQLite header")
	}
}
