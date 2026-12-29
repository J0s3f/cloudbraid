package protondrive

// Backend specific bandwidth limits for file data

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/rclone/rclone/fs"
	"golang.org/x/time/rate"
)

var commandHelp = []fs.CommandHelp{{
	Name:  "data-bandwidth",
	Short: "Show or change Proton file-data bandwidth limits.",
	Long: `This command controls backend-specific aggregate file-data limits.

Directory listings, authentication and other Proton API requests remain
outside these limits. Omit both options to inspect the current values.

Use "off" for unlimited. Values use rclone size suffixes, for example 4.8M.
Runtime changes affect existing transfer readers without restarting rclone.`,
	Opts: map[string]string{
		"upload":   "Aggregate upload file-data limit or off.",
		"download": "Aggregate download file-data limit or off.",
	},
}}

const dataLimitChunkSize = 64 * 1024

// dataRateLimiter is shared by every object of one backend instance.
type dataRateLimiter struct {
	mu      sync.RWMutex
	limiter *rate.Limiter
	limit   fs.SizeSuffix
}

func newDataRateLimiter(limit fs.SizeSuffix) *dataRateLimiter {
	l := new(dataRateLimiter)
	l.set(limit)
	return l
}

func (l *dataRateLimiter) set(limit fs.SizeSuffix) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if limit <= 0 {
		l.limit = -1
		l.limiter = nil
		return
	}
	l.limit = limit
	l.limiter = rate.NewLimiter(rate.Limit(limit), dataLimitChunkSize)
	// Empty the initial burst so low limits take effect immediately.
	l.limiter.AllowN(time.Now(), dataLimitChunkSize)
}

func (l *dataRateLimiter) get() (fs.SizeSuffix, *rate.Limiter) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.limit, l.limiter
}

type limitedDataReader struct {
	ctx     context.Context
	reader  io.Reader
	limiter *dataRateLimiter
}

func (r *limitedDataReader) Read(p []byte) (int, error) {
	_, limiter := r.limiter.get()
	if limiter == nil {
		return r.reader.Read(p)
	}
	if len(p) > dataLimitChunkSize {
		p = p[:dataLimitChunkSize]
	}
	n, err := r.reader.Read(p)
	if n == 0 {
		return n, err
	}
	if waitErr := limiter.WaitN(r.ctx, n); waitErr != nil {
		return 0, waitErr
	}
	return n, err
}

func limitDataReader(ctx context.Context, reader io.Reader, limiter *dataRateLimiter) io.Reader {
	return &limitedDataReader{ctx: ctx, reader: reader, limiter: limiter}
}

type limitedDataReadCloser struct {
	io.Reader
	io.Closer
}

func parseDataLimit(value string) (fs.SizeSuffix, error) {
	var limit fs.SizeSuffix
	if err := limit.Set(value); err != nil {
		return 0, err
	}
	if limit == 0 {
		limit = -1
	}
	return limit, nil
}

// Command implements backend runtime commands.
func (f *Fs) Command(_ context.Context, name string, arg []string, opt map[string]string) (any, error) {
	if name != "data-bandwidth" {
		return nil, fs.ErrorCommandNotFound
	}
	if len(arg) != 0 {
		return nil, errors.New("data-bandwidth takes no positional arguments")
	}
	for key := range opt {
		if key != "upload" && key != "download" {
			return nil, fmt.Errorf("unknown data-bandwidth option %q", key)
		}
	}

	upload, _ := f.uploadLimit.get()
	download, _ := f.downloadLimit.get()
	var err error
	if value, ok := opt["upload"]; ok {
		upload, err = parseDataLimit(value)
		if err != nil {
			return nil, fmt.Errorf("invalid upload limit: %w", err)
		}
	}
	if value, ok := opt["download"]; ok {
		download, err = parseDataLimit(value)
		if err != nil {
			return nil, fmt.Errorf("invalid download limit: %w", err)
		}
	}

	f.uploadLimit.set(upload)
	f.downloadLimit.set(download)
	return map[string]any{
		"upload":                 upload.String(),
		"download":               download.String(),
		"uploadBytesPerSecond":   int64(upload),
		"downloadBytesPerSecond": int64(download),
	}, nil
}
