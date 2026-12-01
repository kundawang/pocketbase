package archive

import (
	"archive/zip"
	"bytes"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
)

// Default limits used when validating uploaded PocketBase backup archives.
//
// The values are intentionally generous enough for real-world PocketBase
// deployments (backups contain the whole pb_data directory, including the
// main and logs databases and all stored files), while still bounding the
// resources that a malicious or corrupted archive can consume during the
// pre-upload validation.
const (
	// DefaultMaxBackupEntries is the maximum number of zip entries
	// (files and directories) allowed in a backup archive.
	DefaultMaxBackupEntries = 100000

	// DefaultMaxBackupEntrySize is the maximum uncompressed size in bytes
	// allowed for a single archive entry (2 GiB).
	DefaultMaxBackupEntrySize int64 = 2 << 30

	// DefaultMaxBackupTotalSize is the maximum sum of the uncompressed
	// sizes of all regular file entries in the archive (16 GiB).
	DefaultMaxBackupTotalSize int64 = 16 << 30
)

// BackupDataDBName is the root-level main database file required by the
// PocketBase backup restore format (see core.RestoreBackup).
const BackupDataDBName = "data.db"

// SQLiteHeader is the magic prefix of every SQLite database file.
var SQLiteHeader = []byte("SQLite format 3\x00")

// Validation errors returned by [ValidateBackup].
//
// They are wrapped with additional context (entry name, limits, etc.) and
// can be inspected with [errors.Is].
var (
	// ErrInvalidBackupArchive indicates that the input is not a well-formed
	// zip archive or that an entry could not be fully decompressed
	// (truncated data, unsupported compression, CRC mismatch, ...).
	ErrInvalidBackupArchive = errors.New("invalid backup zip archive")

	// ErrBackupTooManyEntries indicates that the archive contains more
	// entries than the configured limit.
	ErrBackupTooManyEntries = errors.New("backup archive contains too many entries")

	// ErrBackupEntryTooLarge indicates that a single entry exceeds the
	// configured per-entry uncompressed size limit (either as declared in
	// the zip metadata or as actually decompressed).
	ErrBackupEntryTooLarge = errors.New("backup archive entry exceeds the maximum allowed uncompressed size")

	// ErrBackupTotalTooLarge indicates that the sum of the uncompressed
	// entry sizes exceeds the configured total limit.
	ErrBackupTotalTooLarge = errors.New("backup archive exceeds the maximum allowed total uncompressed size")

	// ErrBackupUnsafePath indicates that an entry path is absolute, contains
	// a parent-directory ("..") segment, a drive prefix or a backslash.
	ErrBackupUnsafePath = errors.New("backup archive contains an unsafe entry path")

	// ErrBackupMissingFile indicates that one of the required root files
	// (eg. data.db) is not present as a regular file.
	ErrBackupMissingFile = errors.New("backup archive is missing a required file")

	// ErrBackupInvalidDatabase indicates that the required data.db entry
	// does not look like a SQLite database.
	ErrBackupInvalidDatabase = errors.New("backup data.db is not a valid SQLite database")
)

// BackupValidationOptions configures [ValidateBackup].
//
// Limit fields with values <= 0 fall back to the DefaultMax* constants.
// A nil RequiredFiles falls back to ["data.db"]; an empty non-nil slice
// disables the required-file check. VerifySQLiteHeader is opt-in; the
// upload endpoint uses [DefaultBackupValidationOptions] which enables it.
type BackupValidationOptions struct {
	// MaxEntries is the maximum number of zip entries (files and dirs).
	// Values <= 0 fall back to [DefaultMaxBackupEntries].
	MaxEntries int

	// MaxEntrySize is the maximum uncompressed size of a single entry.
	// Values <= 0 fall back to [DefaultMaxBackupEntrySize].
	MaxEntrySize int64

	// MaxTotalSize is the maximum total uncompressed size of all regular
	// file entries combined. Values <= 0 fall back to
	// [DefaultMaxBackupTotalSize].
	MaxTotalSize int64

	// RequiredFiles lists root-relative entry names that must exist as
	// regular files (the restore format currently requires "data.db").
	// If nil it defaults to []string{[BackupDataDBName]}.
	// Set it to an empty non-nil slice to disable the required-file check.
	RequiredFiles []string

	// VerifySQLiteHeader checks that the data.db entry starts with the
	// SQLite magic header.
	VerifySQLiteHeader bool
}

// DefaultBackupValidationOptions returns the options used by the
// authenticated backup upload endpoint.
func DefaultBackupValidationOptions() BackupValidationOptions {
	return BackupValidationOptions{
		MaxEntries:         DefaultMaxBackupEntries,
		MaxEntrySize:       DefaultMaxBackupEntrySize,
		MaxTotalSize:       DefaultMaxBackupTotalSize,
		RequiredFiles:      []string{BackupDataDBName},
		VerifySQLiteHeader: true,
	}
}

func (o BackupValidationOptions) withDefaults() BackupValidationOptions {
	if o.MaxEntries <= 0 {
		o.MaxEntries = DefaultMaxBackupEntries
	}
	if o.MaxEntrySize <= 0 {
		o.MaxEntrySize = DefaultMaxBackupEntrySize
	}
	if o.MaxTotalSize <= 0 {
		o.MaxTotalSize = DefaultMaxBackupTotalSize
	}
	if o.RequiredFiles == nil {
		o.RequiredFiles = []string{BackupDataDBName}
	}
	return o
}

// BackupValidationReport contains the aggregate statistics collected while
// validating an archive.
type BackupValidationReport struct {
	// Entries is the total number of zip entries encountered.
	Entries int

	// Files is the number of regular file entries that were streamed.
	Files int

	// Directories is the number of directory entries encountered.
	Directories int

	// UncompressedSize is the sum of the actual decompressed bytes of all
	// regular file entries.
	UncompressedSize int64

	// RequiredFound lists the required files that were found.
	RequiredFound []string
}

// ValidateBackup streams and validates a PocketBase backup zip archive in
// the format produced by core.CreateBackup and consumed by
// core.RestoreBackup.
//
// r must provide random access to the complete archive of size bytes
// (for example an *os.File, *bytes.Reader or mime/multipart.File).
//
// The validation is streaming: the zip central directory is read via
// [zip.NewReader] and every regular entry is fully decompressed through
// bounded readers, so truncated archives, corrupted entry data (including
// CRC mismatches), zip bombs (both forged metadata sizes and actual
// decompression amplification), excessive entry counts and unsafe paths
// are rejected before the archive is persisted. The archive content itself
// is never fully read into memory.
func ValidateBackup(r io.ReaderAt, size int64, opts BackupValidationOptions) (BackupValidationReport, error) {
	opts = opts.withDefaults()

	zr, err := zip.NewReader(r, size)
	if err != nil && !errors.Is(err, zip.ErrInsecurePath) {
		return BackupValidationReport{}, fmt.Errorf("%w: %v", ErrInvalidBackupArchive, err)
	}
	// Note: zip.NewReader may return a non-nil reader together with
	// zip.ErrInsecurePath under a specific GODEBUG setting. We perform our
	// own strict path validation below, so the stdlib error is ignored here.

	report := BackupValidationReport{
		RequiredFound: make([]string, 0, len(opts.RequiredFiles)),
	}

	required := make(map[string]bool, len(opts.RequiredFiles))
	for _, name := range opts.RequiredFiles {
		required[normalizeRootEntryName(name)] = false
	}

	var totalActual int64

	for _, f := range zr.File {
		report.Entries++
		if report.Entries > opts.MaxEntries {
			return report, fmt.Errorf(
				"%w: found %d entries, limit is %d",
				ErrBackupTooManyEntries, report.Entries, opts.MaxEntries,
			)
		}

		if err := ValidateEntryPath(f.Name); err != nil {
			return report, err
		}

		cleanName := path.Clean(f.Name)

		if f.FileInfo().IsDir() || strings.HasSuffix(f.Name, "/") {
			report.Directories++
			continue
		}

		if !f.FileInfo().Mode().IsRegular() {
			// Symbolic links, named pipes, sockets and other irregular
			// entries are skipped by archive.Extract during restore, so
			// they are not counted as files and their content is not
			// streamed. The path check above still applies to them.
			continue
		}

		// Metadata-based limits evaluated before touching the entry data.
		// This is what catches "zip bomb metadata" archives that declare
		// enormous uncompressed sizes while carrying only a tiny payload.
		declaredSize := int64(f.UncompressedSize64)
		if declaredSize > opts.MaxEntrySize {
			return report, fmt.Errorf(
				"%w: entry %q declares %d uncompressed bytes (limit %d)",
				ErrBackupEntryTooLarge, f.Name, declaredSize, opts.MaxEntrySize,
			)
		}
		if totalActual+declaredSize > opts.MaxTotalSize {
			return report, fmt.Errorf(
				"%w: entry %q would bring the total to %d uncompressed bytes (limit %d)",
				ErrBackupTotalTooLarge, f.Name, totalActual+declaredSize, opts.MaxTotalSize,
			)
		}

		rc, err := f.Open()
		if err != nil {
			return report, fmt.Errorf("%w: cannot open entry %q: %v", ErrInvalidBackupArchive, f.Name, err)
		}

		// Bound the actual decompressed bytes of this entry and of the
		// whole archive. The LimitReader allowance is one byte larger than
		// the budget so that an over-budget stream is detected by the
		// counted length rather than by a reader error.
		entryBudget := opts.MaxEntrySize
		totalBudget := opts.MaxTotalSize - totalActual
		readBudget := entryBudget
		if totalBudget < readBudget {
			readBudget = totalBudget
		}
		if readBudget < 0 {
			readBudget = 0
		}

		counter := &byteCounter{}
		sniffer := &prefixSniffer{maxBytes: len(SQLiteHeader)}

		limited := io.LimitReader(rc, readBudget+1)
		_, copyErr := io.Copy(io.MultiWriter(counter, sniffer), limited)
		closeErr := rc.Close()

		n := counter.n
		if copyErr != nil {
			return report, fmt.Errorf("%w: cannot read entry %q: %v", ErrInvalidBackupArchive, f.Name, copyErr)
		}
		if closeErr != nil {
			return report, fmt.Errorf("%w: cannot finish reading entry %q: %v", ErrInvalidBackupArchive, f.Name, closeErr)
		}

		if n > entryBudget || totalActual+n > opts.MaxTotalSize {
			return report, fmt.Errorf(
				"%w: entry %q decompressed to %d bytes (per-entry limit %d, total limit %d)",
				ErrBackupEntryTooLarge, f.Name, n, opts.MaxEntrySize, opts.MaxTotalSize,
			)
		}

		totalActual += n
		report.Files++
		report.UncompressedSize = totalActual

		if _, isRequired := required[cleanName]; isRequired {
			required[cleanName] = true
			report.RequiredFound = append(report.RequiredFound, cleanName)

			if opts.VerifySQLiteHeader && cleanName == BackupDataDBName && !sniffer.hasPrefix(SQLiteHeader) {
				return report, fmt.Errorf(
					"%w: %q must start with the SQLite magic header %q",
					ErrBackupInvalidDatabase, BackupDataDBName, string(SQLiteHeader),
				)
			}
		}
	}

	for name, found := range required {
		if !found {
			return report, fmt.Errorf("%w: %q", ErrBackupMissingFile, name)
		}
	}

	return report, nil
}

// ValidateEntryPath reports whether name is a safe relative ZIP entry path
// that can be extracted inside a target directory without escaping it.
//
// ZIP entry names conventionally use forward slashes. The check rejects:
//   - empty names and names containing NUL bytes;
//   - backslashes (ambiguous separators, especially on Windows);
//   - absolute paths ("/etc/passwd", "//server/share");
//   - Windows drive prefixes ("C:/foo", "C:foo");
//   - any ".." parent-directory segment (eg. "../x", "a/../../x").
func ValidateEntryPath(name string) error {
	if name == "" {
		return fmt.Errorf("%w: empty entry name", ErrBackupUnsafePath)
	}

	if strings.ContainsRune(name, 0) {
		return fmt.Errorf("%w: entry name %q contains a NUL byte", ErrBackupUnsafePath, name)
	}

	if strings.Contains(name, `\`) {
		return fmt.Errorf("%w: entry name %q contains a backslash", ErrBackupUnsafePath, name)
	}

	if path.IsAbs(name) {
		return fmt.Errorf("%w: entry name %q is absolute", ErrBackupUnsafePath, name)
	}

	if len(name) >= 2 && isASCIILetter(name[0]) && name[1] == ':' {
		return fmt.Errorf("%w: entry name %q contains a drive prefix", ErrBackupUnsafePath, name)
	}

	clean := path.Clean(name)
	if clean == ".." || strings.HasPrefix(clean, "../") {
		return fmt.Errorf("%w: entry name %q escapes the archive root", ErrBackupUnsafePath, name)
	}

	return nil
}

// normalizeRootEntryName cleans a required-file name provided by the caller
// and makes it root-relative (a leading slash is tolerated).
func normalizeRootEntryName(name string) string {
	name = strings.TrimPrefix(name, "/")
	return path.Clean(name)
}

func isASCIILetter(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

// byteCounter counts the number of bytes written through it.
type byteCounter struct {
	n int64
}

func (c *byteCounter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}

// prefixSniffer captures the first maxBytes of a stream so that callers can
// inspect a file magic header without buffering the whole entry.
type prefixSniffer struct {
	buf      []byte
	n        int
	maxBytes int
}

func (s *prefixSniffer) Write(p []byte) (int, error) {
	if s.buf == nil {
		s.buf = make([]byte, s.maxBytes)
	}
	if s.n < s.maxBytes {
		s.n += copy(s.buf[s.n:], p)
	}
	return len(p), nil
}

func (s *prefixSniffer) hasPrefix(prefix []byte) bool {
	return s.n >= len(prefix) && bytes.Equal(s.buf[:len(prefix)], prefix)
}
