package archive_test

import (
	"archive/zip"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pocketbase/pocketbase/tools/archive"
)

// zipFixtureEntry describes a single entry for the low-level zip fixture builder.
type zipFixtureEntry struct {
	name      string
	content   []byte
	method    uint16
	dir       bool
	forgeSize uint64 // if > 0, patch the central directory uncompressed size to this value
}

// buildZipFixture writes a zip archive from the provided entries.
//
// When an entry sets forgeSize, the central directory's uncompressed size
// field is patched in place after writing, simulating a malicious archive
// that lies about its metadata (zip bomb metadata).
func buildZipFixture(t *testing.T, entries []zipFixtureEntry) []byte {
	t.Helper()

	buf := new(bytes.Buffer)
	zw := zip.NewWriter(buf)

	for _, e := range entries {
		h := &zip.FileHeader{
			Name:   e.name,
			Method: e.method,
		}
		if e.dir || strings.HasSuffix(e.name, "/") {
			h.Name = strings.TrimSuffix(e.name, "/") + "/"
			h.Method = zip.Store
		}
		if h.Method == 0 {
			h.Method = zip.Deflate
		}

		w, err := zw.CreateHeader(h)
		if err != nil {
			t.Fatalf("CreateHeader(%q): %v", e.name, err)
		}
		if !e.dir && len(e.content) > 0 {
			if _, err := w.Write(e.content); err != nil {
				t.Fatalf("write entry %q: %v", e.name, err)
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
		raw = patchCentralUncompressedSize(t, raw, e.name, e.forgeSize)
	}

	return raw
}

// patchCentralUncompressedSize locates the central directory record for the
// given entry name and overwrites its 32-bit uncompressed size field.
func patchCentralUncompressedSize(t *testing.T, raw []byte, name string, size uint64) []byte {
	t.Helper()

	if size > 0xffffffff {
		t.Fatalf("forgeSize %d does not fit the 32-bit central directory field; use a ZIP64 fixture", size)
	}

	needle := []byte{0x50, 0x4b, 0x01, 0x02} // central file header signature
	idx := -1
	for i := 0; i+46 <= len(raw); i++ {
		if !bytes.Equal(raw[i:i+4], needle) {
			continue
		}
		nameLen := int(uint16(raw[i+28]) | uint16(raw[i+29])<<8)
		gotName := string(raw[i+46 : i+46+nameLen])
		if gotName == name {
			idx = i
			break
		}
	}

	if idx < 0 {
		t.Fatalf("central directory record for %q not found", name)
	}

	out := append([]byte(nil), raw...)
	// uncompressed size is at offset 24 in the central header (4 bytes, LE)
	out[idx+24] = byte(size)
	out[idx+25] = byte(size >> 8)
	out[idx+26] = byte(size >> 16)
	out[idx+27] = byte(size >> 24)

	return out
}

func sqliteHeaderPayload(extra ...byte) []byte {
	payload := append([]byte(archive.SQLiteHeader), extra...)
	return payload
}

func validateBytes(t *testing.T, raw []byte, opts archive.BackupValidationOptions) (archive.BackupValidationReport, error) {
	t.Helper()
	return archive.ValidateBackup(bytes.NewReader(raw), int64(len(raw)), opts)
}

func TestValidateBackupAcceptsValidArchive(t *testing.T) {
	t.Parallel()

	raw := buildZipFixture(t, []zipFixtureEntry{
		{name: "data.db", content: sqliteHeaderPayload(make([]byte, 4096)...), method: zip.Deflate},
		{name: "auxiliary.db", content: sqliteHeaderPayload(make([]byte, 1024)...), method: zip.Deflate},
		{name: ".gitignore", content: []byte("*.db-wal\n*.db-shm\n"), method: zip.Deflate},
		{name: "storage/", dir: true},
		{name: "storage/col/abc/file.txt", content: []byte("hello storage"), method: zip.Deflate},
		{name: "storage/col/abc/image.png", content: bytes.Repeat([]byte{0x89, 0x50, 0x4e, 0x47}, 100), method: zip.Store},
	})

	report, err := validateBytes(t, raw, archive.DefaultBackupValidationOptions())
	if err != nil {
		t.Fatalf("expected valid backup, got error: %v", err)
	}

	if report.Entries != 6 {
		t.Fatalf("expected 6 entries, got %d", report.Entries)
	}
	if report.Files != 5 {
		t.Fatalf("expected 5 files, got %d", report.Files)
	}
	if report.Directories != 1 {
		t.Fatalf("expected 1 directory, got %d", report.Directories)
	}
	if len(report.RequiredFound) != 1 || report.RequiredFound[0] != "data.db" {
		t.Fatalf("expected data.db in RequiredFound, got %v", report.RequiredFound)
	}
	if report.UncompressedSize <= 0 {
		t.Fatal("expected positive uncompressed size")
	}

	// the same archive must validate from an *os.File (io.ReaderAt path)
	dir := t.TempDir()
	path := filepath.Join(dir, "valid.zip")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archive.ValidateBackup(f, info.Size(), archive.DefaultBackupValidationOptions()); err != nil {
		t.Fatalf("expected validation from *os.File to succeed, got %v", err)
	}
}

func TestValidateBackupAcceptsArchiveWithoutOptionalDBs(t *testing.T) {
	t.Parallel()

	// minimal archive with only the required data.db (SQLite header)
	raw := buildZipFixture(t, []zipFixtureEntry{
		{name: "data.db", content: sqliteHeaderPayload(), method: zip.Store},
	})

	if _, err := validateBytes(t, raw, archive.DefaultBackupValidationOptions()); err != nil {
		t.Fatalf("expected minimal backup to be valid, got %v", err)
	}

	// required-file check can be disabled
	rawEmpty := buildZipFixture(t, nil)
	if _, err := validateBytes(t, rawEmpty, archive.BackupValidationOptions{
		RequiredFiles: []string{},
	}); err != nil {
		t.Fatalf("expected empty zip to pass with disabled required files, got %v", err)
	}
}

func TestValidateBackupRejectsEmptyZip(t *testing.T) {
	t.Parallel()

	raw := buildZipFixture(t, nil)
	_, err := validateBytes(t, raw, archive.DefaultBackupValidationOptions())
	if !errors.Is(err, archive.ErrBackupMissingFile) {
		t.Fatalf("expected ErrBackupMissingFile, got %v", err)
	}
}

func TestValidateBackupRejectsMissingDataDB(t *testing.T) {
	t.Parallel()

	raw := buildZipFixture(t, []zipFixtureEntry{
		{name: "auxiliary.db", content: sqliteHeaderPayload(make([]byte, 16)...), method: zip.Deflate},
		{name: "storage/", dir: true},
		{name: "storage/x.txt", content: []byte("x"), method: zip.Store},
	})

	_, err := validateBytes(t, raw, archive.DefaultBackupValidationOptions())
	if !errors.Is(err, archive.ErrBackupMissingFile) {
		t.Fatalf("expected ErrBackupMissingFile, got %v", err)
	}
}

func TestValidateBackupRejectsCorruptDatabaseHeader(t *testing.T) {
	t.Parallel()

	raw := buildZipFixture(t, []zipFixtureEntry{
		{name: "data.db", content: []byte("this is definitely not a sqlite database"), method: zip.Deflate},
	})

	_, err := validateBytes(t, raw, archive.DefaultBackupValidationOptions())
	if !errors.Is(err, archive.ErrBackupInvalidDatabase) {
		t.Fatalf("expected ErrBackupInvalidDatabase, got %v", err)
	}

	// without the header check the structurally valid archive passes
	if _, err := validateBytes(t, raw, archive.BackupValidationOptions{
		VerifySQLiteHeader: false,
	}); err != nil {
		t.Fatalf("expected archive to pass without SQLite header verification, got %v", err)
	}
}

func TestValidateBackupRejectsTruncatedArchive(t *testing.T) {
	t.Parallel()

	raw := buildZipFixture(t, []zipFixtureEntry{
		{name: "data.db", content: sqliteHeaderPayload(bytes.Repeat([]byte("x"), 200000)...), method: zip.Deflate},
		{name: "storage/big.bin", content: bytes.Repeat([]byte{1, 2, 3, 4}, 50000), method: zip.Deflate},
	})

	cases := []struct {
		name  string
		cutAt int // fraction of the original length kept
	}{
		{name: "cut last 10 percent", cutAt: 90},
		{name: "cut in half", cutAt: 50},
		{name: "only first quarter", cutAt: 25},
		{name: "single byte", cutAt: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var truncated []byte
			if tc.cutAt == 0 {
				truncated = raw[:1]
			} else {
				truncated = raw[:len(raw)*tc.cutAt/100]
			}

			_, err := validateBytes(t, truncated, archive.DefaultBackupValidationOptions())
			if !errors.Is(err, archive.ErrInvalidBackupArchive) {
				t.Fatalf("expected truncated archive to fail with ErrInvalidBackupArchive, got %v", err)
			}
		})
	}
}

func TestValidateBackupRejectsNonZipContent(t *testing.T) {
	t.Parallel()

	for _, content := range [][]byte{
		[]byte("not a zip at all"),
		{0x50, 0x4b, 0x03, 0x04, 0x00, 0x00}, // local header signature only
		bytes.Repeat([]byte{0xff}, 1024),
	} {
		_, err := validateBytes(t, content, archive.DefaultBackupValidationOptions())
		if !errors.Is(err, archive.ErrInvalidBackupArchive) {
			t.Fatalf("expected ErrInvalidBackupArchive for %d bytes, got %v", len(content), err)
		}
	}
}

func TestValidateBackupRejectsBombMetadata(t *testing.T) {
	t.Parallel()

	// A tiny archive whose central directory claims data.db is ~3 GiB.
	raw := buildZipFixture(t, []zipFixtureEntry{
		{
			name:      "data.db",
			content:   sqliteHeaderPayload([]byte("tiny")...),
			method:    zip.Store,
			forgeSize: 3 << 30,
		},
	})

	opts := archive.DefaultBackupValidationOptions()
	_, err := validateBytes(t, raw, opts)
	if !errors.Is(err, archive.ErrBackupEntryTooLarge) {
		t.Fatalf("expected ErrBackupEntryTooLarge for forged metadata, got %v", err)
	}

	// With tight custom limits the same fixture is rejected even earlier
	// (metadata check uses the configured per-entry limit).
	tight := archive.BackupValidationOptions{
		MaxEntries:         10,
		MaxEntrySize:       1 << 20,
		MaxTotalSize:       2 << 20,
		RequiredFiles:      []string{archive.BackupDataDBName},
		VerifySQLiteHeader: false,
	}
	if _, err := validateBytes(t, raw, tight); !errors.Is(err, archive.ErrBackupEntryTooLarge) {
		t.Fatalf("expected tight limits to reject bomb metadata, got %v", err)
	}
}

func TestValidateBackupRejectsRealDecompressionBomb(t *testing.T) {
	t.Parallel()

	// Highly compressible payload: 1 MiB of zeroes shrinks to ~1 KiB,
	// but the actual decompressed stream must be capped.
	raw := buildZipFixture(t, []zipFixtureEntry{
		{name: "data.db", content: sqliteHeaderPayload(bytes.Repeat([]byte{0}, 1<<20)...), method: zip.Deflate},
	})

	opts := archive.BackupValidationOptions{
		MaxEntries:         10,
		MaxEntrySize:       64 << 10,  // 64 KiB per entry
		MaxTotalSize:       128 << 10, // 128 KiB total
		RequiredFiles:      []string{archive.BackupDataDBName},
		VerifySQLiteHeader: true, // the header is within the first bytes
	}

	_, err := validateBytes(t, raw, opts)
	if !errors.Is(err, archive.ErrBackupEntryTooLarge) && !errors.Is(err, archive.ErrBackupTotalTooLarge) {
		// either limit may trigger depending on accounting order
		t.Fatalf("expected a size-limit error for decompression bomb, got %v", err)
	}
}

func TestValidateBackupRejectsTooManyEntries(t *testing.T) {
	t.Parallel()

	const total = 12
	entries := make([]zipFixtureEntry, 0, total)
	for i := 0; i < total; i++ {
		entries = append(entries, zipFixtureEntry{
			name:    fmt.Sprintf("files/f%03d.txt", i),
			content: []byte("x"),
			method:  zip.Store,
		})
	}
	entries = append(entries, zipFixtureEntry{
		name:    "data.db",
		content: sqliteHeaderPayload(),
		method:  zip.Store,
	})

	raw := buildZipFixture(t, entries)

	opts := archive.BackupValidationOptions{
		MaxEntries:         5,
		MaxEntrySize:       1 << 20,
		MaxTotalSize:       1 << 20,
		RequiredFiles:      []string{archive.BackupDataDBName},
		VerifySQLiteHeader: false,
	}

	_, err := validateBytes(t, raw, opts)
	if !errors.Is(err, archive.ErrBackupTooManyEntries) {
		t.Fatalf("expected ErrBackupTooManyEntries, got %v", err)
	}
}

func TestValidateBackupRejectsUnsafePaths(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		entry   string
		wantErr error
	}{
		{name: "absolute unix", entry: "/tmp/pb-evil/absolute.txt", wantErr: archive.ErrBackupUnsafePath},
		{name: "absolute etc", entry: "/etc/passwd", wantErr: archive.ErrBackupUnsafePath},
		{name: "parent traversal", entry: "../pb-evil/outside.txt", wantErr: archive.ErrBackupUnsafePath},
		{name: "nested parent traversal", entry: "storage/../../outside.txt", wantErr: archive.ErrBackupUnsafePath},
		{name: "bare parent", entry: "..", wantErr: archive.ErrBackupUnsafePath},
		{name: "windows drive", entry: "C:/Windows/system32/config/sam", wantErr: archive.ErrBackupUnsafePath},
		{name: "backslash", entry: `storage\..\evil.txt`, wantErr: archive.ErrBackupUnsafePath},
		{name: "empty", entry: "", wantErr: archive.ErrBackupUnsafePath},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			entries := []zipFixtureEntry{
				{name: "data.db", content: sqliteHeaderPayload(), method: zip.Store},
				{name: tc.entry, content: []byte("evil"), method: zip.Store},
			}
			// the empty name cannot be created through zip.Writer, so test
			// the path helper directly for that case.
			if tc.entry == "" {
				if err := archive.ValidateEntryPath(""); !errors.Is(err, archive.ErrBackupUnsafePath) {
					t.Fatalf("expected ErrBackupUnsafePath, got %v", err)
				}
				return
			}

			raw := buildZipFixture(t, entries)
			_, err := validateBytes(t, raw, archive.DefaultBackupValidationOptions())
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v for path %q, got %v", tc.wantErr, tc.entry, err)
			}
		})
	}
}

func TestValidateEntryPathAllowsSafeNames(t *testing.T) {
	t.Parallel()

	safe := []string{
		"data.db",
		"auxiliary.db",
		".gitignore",
		"storage/9n89pl5vkct6330/la4y2w4o98acwuj/file.png",
		"storage/_pb_users_auth_/4q1xlclmfloku33/a-b_c.D.png",
		"./data.db",
		"foo/../data.db",
		"foo/./bar/baz.txt",
		"@test4.zip",
	}

	for _, name := range safe {
		if err := archive.ValidateEntryPath(name); err != nil {
			t.Fatalf("expected %q to be safe, got %v", name, err)
		}
	}
}

// TestValidateBackupStreamsWithoutFullBuffer is a lightweight guard that the
// validator consumes the archive through the ReaderAt interface and does not
// require an in-memory copy of the whole upload: a reader that fails if more
// than the zip central-directory region is read sequentially... (the main
// guarantee is structural; this mainly exercises the ReaderAt path with a
// non-bytes reader).
func TestValidateBackupWithSectionReader(t *testing.T) {
	t.Parallel()

	raw := buildZipFixture(t, []zipFixtureEntry{
		{name: "data.db", content: sqliteHeaderPayload(bytes.Repeat([]byte("z"), 1024)...), method: zip.Deflate},
	})

	sr := io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw)))
	if _, err := archive.ValidateBackup(sr, int64(len(raw)), archive.DefaultBackupValidationOptions()); err != nil {
		t.Fatalf("expected validation via SectionReader to succeed, got %v", err)
	}
}
