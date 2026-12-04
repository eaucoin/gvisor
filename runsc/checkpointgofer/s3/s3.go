// Copyright 2026 The gVisor Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package s3 provides support for state files stored in S3-compatible object
// stores, such as Amazon S3, MinIO, SeaweedFS or Ceph's RADOS Gateway.
package s3

import (
	"context"
	"crypto/tls"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointfiles"
	"gvisor.dev/gvisor/pkg/sentry/state/checkpointimage"
	"gvisor.dev/gvisor/pkg/sentry/state/stateio"
	"gvisor.dev/gvisor/pkg/sentry/state/stateipc"
)

const (
	// Read tuning parameters. 16 MiB reads, 8 in flight, deliver about
	// 950 MiB/s from a SeaweedFS store answering ranged GETs in about 1 ms,
	// and the pages that a fault waits for after one request; 1 MiB reads
	// deliver half as much.
	manifestFileMaxReadBytes        = 1 << 20 // 1 MiB
	manifestFileMaxReadParallel     = 2
	miscFileMaxReadBytes            = 1 << 20 // 1 MiB
	miscFileMaxReadParallel         = 8
	defaultPagesFileMaxReadBytes    = 16 << 20 // 16 MiB
	defaultPagesFileMaxReadParallel = 8

	// Write tuning parameters. Files are uploaded in parts of a multipart
	// upload; a file smaller than a part is uploaded with one PUT. Writer
	// holds at most maxParallelParts+1 parts in memory.
	manifestFileMaxWriteBytes        = 2 << 20 // 2 MiB
	manifestFileMaxWriteParallel     = 2
	miscFileMaxWriteBytes            = 2 << 20 // 2 MiB
	miscFileMaxWriteParallel         = 4
	miscFilePartBytes                = 8 << 20 // 8 MiB
	miscFileMaxParallelParts         = 2
	pagesFileMaxWriteBytes           = 32 << 20 // 32 MiB
	pagesFileMaxWriteParallel        = 4
	defaultPagesFilePartBytes        = 32 << 20 // 32 MiB
	defaultPagesFileMaxParallelParts = 4

	// minPartBytes and maxPartBytes bound the size of the parts of a
	// multipart upload, other than the last.
	minPartBytes = 5 << 20 // 5 MiB
	maxPartBytes = 5 << 30 // 5 GiB

	// Defaults of FileServerOptions.
	defaultMaxAttempts         = 5
	defaultRequestTimeout      = 30 * time.Second
	defaultMinRequestBandwidth = 1 << 20 // 1 MiB/s

	// defaultRegion is the region requests to a store other than AWS are
	// signed for if none is configured, as most such stores expect.
	defaultRegion = "us-east-1"

	// contentType is the Content-Type of the objects this package creates.
	contentType = "application/octet-stream"
)

// retryMaxBackoff is the maximum delay between attempts of a request. It is a
// variable for tests.
var retryMaxBackoff = 20 * time.Second

// FileServer implements stateipc.AsyncFileServerImpl for checkpoint files in
// an S3 bucket.
type FileServer struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	client *s3.Client
	opts   FileServerOptions
	retry  retryPolicy

	// cache, if not nil, caches the pages files read (CacheDir).
	cache *pagesCache

	// urls is the source of the URLs of FileServerOptions.URLsFile, if not
	// nil.
	urls *urlSource

	// served, if not nil, counts the bytes of pages files read
	// (FileServerOptions.ServedFile).
	served *servedBytes

	// compressed holds the pages files stored compressed, by the path they
	// are read at (FileServerOptions.CompressedPages).
	compressed map[string]*compressedFile

	// decoding holds a token for each frame of a compressed pages file being
	// decoded: as many as the CPUs the gofer may use (decodingCPUs), those
	// of the sandbox's cgroup it runs in, so that decoding takes no more of
	// them than there are, which the Sentry shares. It is nil if no pages
	// file is stored compressed.
	decoding chan struct{}
}

// FileServerOptions provides options to NewFileServer.
type FileServerOptions struct {
	// AllowCheckpointReads enables checkpoint reading.
	AllowCheckpointReads bool

	// AllowCheckpointWrites enables checkpoint writing.
	AllowCheckpointWrites bool

	// AllowFSCheckpointReads enables filesystem checkpoint reading.
	AllowFSCheckpointReads bool

	// AllowFSCheckpointWrites enables filesystem checkpoint writing.
	AllowFSCheckpointWrites bool

	// Endpoint is the URL of the store, e.g. "https://s3.example.com". If it
	// is empty, the AWS endpoint of Region is used.
	Endpoint string

	// Socket, if not empty, is the absolute path of a Unix domain socket on
	// which the store at Endpoint is served: requests connect to it, whatever
	// Endpoint's host, and not through a proxy. Each connection dials it anew,
	// so that a store that comes back on a new socket at the path, as a
	// process that restarts does, is found there. It requires an Endpoint.
	Socket string

	// Region is the region that requests are signed for. If it is empty, the
	// AWS SDK's configuration (AWS_REGION, the shared configuration file)
	// provides it, or, with an Endpoint, it is "us-east-1".
	Region string

	// Bucket is the bucket containing checkpoint files.
	Bucket string

	// ObjectPrefix is prepended to each filename to form object keys.
	ObjectPrefix string

	// LayersPrefix, if not empty, is prepended to "<digest>/<filename>" to
	// form the keys of the files of the image's layers (see
	// checkpointimage.LayerPath), which are otherwise read under ObjectPrefix,
	// as "layers/<digest>/<filename>". A store can then keep each image once,
	// under its digest, as the layer of the images after it.
	LayersPrefix string

	// UsePathStyle addresses the bucket in the URL's path
	// (https://host/bucket/key) rather than in its host name
	// (https://bucket.host/key), as most stores other than AWS require.
	UsePathStyle bool

	// If Credentials is not nil, it provides the credentials that sign
	// requests. Otherwise, the AWS SDK's default chain provides them: the
	// environment, the shared credentials and configuration files (with
	// SharedCredentialsFile and Profile, if set), web identity, and container
	// and instance metadata.
	Credentials           aws.CredentialsProvider
	SharedCredentialsFile string
	Profile               string

	// MaxAttempts is the number of attempts of each request, which are
	// retried on throttling, server errors and connection errors with
	// exponential backoff. If it is 0, it is 5.
	MaxAttempts int

	// RequestTimeout bounds each request, with its retries, plus the time to
	// transfer its bytes at MinRequestBandwidth (bytes per second), so that a
	// stalled store fails a checkpoint or restore rather than hangs it. If
	// they are 0, they are 30 seconds and 1 MiB/s.
	RequestTimeout      time.Duration
	MinRequestBandwidth uint64

	// PagesFileReadBytes and PagesFileReadParallel are the size of reads of
	// the pages file and the number of reads in flight. If they are 0, they
	// are 16 MiB and 8.
	PagesFileReadBytes    uint64
	PagesFileReadParallel int

	// If PagesRetryWhileRunning is true, reads of pages files (an image's and
	// its layers') that fail as they may not again, as when the store is away
	// for a while, are retried for as long as the FileServer runs, with
	// backoff of at most 10 seconds, rather than MaxAttempts times. A restore
	// that loads its pages in the background then waits for the store to come
	// back, where its pages would otherwise never be loaded and the sandbox
	// could not use them; an application that touches a page not yet loaded
	// waits too. Its other files are read as MaxAttempts says, so that a restore
	// whose store is away fails before it begins.
	PagesRetryWhileRunning bool

	// PagesFilePartBytes and PagesFileWriteParallel are the size of the parts
	// in which the pages file is uploaded and the number of parts uploaded at
	// once. If they are 0, they are 32 MiB and 4.
	PagesFilePartBytes     int
	PagesFileWriteParallel int

	// ETags, if not nil, holds the ETag of each file to read that has one,
	// by the path the file is opened at (e.g. "pages.img", or
	// "layers/<digest>/pages.img" for a layer's): every GET of the file asks
	// the store for that version of its object (If-Match), so that a read
	// fails, without being retried, where the store holds another version
	// (ESTALE) or none (ENOENT), as it does where the object was lost or
	// written over since its ETag was taken.
	ETags map[string]string

	// CacheDir, if not nil, is a directory of the node's that holds a file for
	// each pages file of the image to cache, at the path that the FileServer
	// serves it at, which it writes the bytes it reads of the pages file into,
	// checked against the image's page hashes, and marks (see pagesCache).
	// The FileServer opens files beneath it alone, and closes it.
	CacheDir *os.File

	// URLsFile, if not empty, is the path of a file holding, as a JSON
	// object, the URL that each file to read is read at, by the path the file
	// is opened at (as ETags), presigned for GET with the store's query
	// authentication (such as Signature Version 4's X-Amz-Signature) by a
	// host that holds the store's credentials: the FileServer then holds
	// none, and signs nothing. Each GET of a file is made to its URL as given,
	// with the Range and If-Match it asks, which such a URL does not sign,
	// and none of the store's own headers (x-amz-*), which its signature
	// would have to. A file without a URL is not opened, nor is any file for
	// writing. The host signs the URLs for a short time, and signs them
	// again as they near their expiry, replacing the file whole: the
	// FileServer reads it again once a URL has less than a third of its life
	// left, and once where the store refuses a URL (403) if the file has
	// changed since; otherwise a refusal is final. The file must be readable
	// by its owner alone, as credentials are, and a URL's query, which grants
	// its reads, is never logged.
	URLsFile string

	// ServedFile, if not empty, is the path of a file that the FileServer
	// keeps the number of bytes of pages files it has read from the store in,
	// and the number of GETs of them it made, as two decimal numbers, a space
	// between them, and a newline: of each pages file, the image's and its
	// layers', the bytes of the ranges its answers delivered, each byte
	// counted once however often it was read, counted as they arrive; and
	// each GET as it is made, answered or not, so that a reader can tell reads
	// that go on while the store is away, and delivers nothing, from reads
	// that ended. The file is replaced whole, written beside it and renamed
	// over it, within servedFileEvery of a change and as the FileServer is
	// destroyed, so that whoever reads it reads whole counts.
	ServedFile string

	// CompressedPages, if not nil, holds the pages files to read that are
	// stored compressed, by the path the file is opened at (as ETags): each
	// is read from the object of its key with compressedPagesSuffix, ".lz4",
	// a seekable file of LZ4 blocks of its bytes (see seekable.go), as the
	// file it holds. ETags and URLs of such a file are those of that object;
	// ServedFile counts the bytes of the pages file its reads deliver,
	// decompressed, as it counts those of one stored as it is.
	CompressedPages map[string]CompressedPages

	// If Trace is true, each GET of a pages file is logged as it ends, as a
	// line beginning "S3 read trace:", with the kind of the read it serves
	// and, of a compressed one, how long decoding its frames took; and each
	// pages file's reader logs its GETs, how many frames it decodes at once
	// and the process's CPU time as it closes.
	Trace bool
}

// CompressedPages describes a pages file stored compressed
// (FileServerOptions.CompressedPages).
type CompressedPages struct {
	// Codec is the codec it is stored with: "lz4", the one a FileServer
	// reads, which the options name so that a reader of another refuses them.
	Codec string `json:"codec"`

	// Size is the size of the pages file, decompressed.
	Size int64 `json:"size"`

	// StoredSize is the size of the object that holds it, compressed.
	StoredSize int64 `json:"stored_size"`

	// SeekTableBytes is the size of the skippable frame that holds the
	// stored file's seek table, at its end: the FileServer reads it, and no
	// more, with one GET.
	SeekTableBytes int64 `json:"seek_table_bytes"`

	// SeekTableSHA256 is the SHA-256 of that skippable frame, in lowercase
	// hex, which its reader checks: the table says where each frame of the
	// file begins and what it decodes to, and so where each of the file's
	// bytes is, which each frame's own checks cannot tell.
	SeekTableSHA256 string `json:"seek_table_sha256"`
}

// ParsePagesRetry returns the FileServerOptions.PagesRetryWhileRunning that
// value, the pages_retry option of a checkpoint gofer's S3 options, says: false
// for "", true for "while-running".
func ParsePagesRetry(value string) (bool, error) {
	switch value {
	case "":
		return false, nil
	case "while-running":
		return true, nil
	}
	return false, fmt.Errorf("unknown pages_retry value %q", value)
}

// checkSocket returns an error unless socket, FileServerOptions.Socket, is the
// absolute path of a Unix domain socket and endpoint is not empty.
func checkSocket(socket, endpoint string) error {
	if endpoint == "" {
		return fmt.Errorf("socket %q requires an endpoint", socket)
	}
	if !filepath.IsAbs(socket) {
		return fmt.Errorf("socket %q is not an absolute path", socket)
	}
	fi, err := os.Stat(socket)
	if err != nil {
		return fmt.Errorf("socket: %w", err)
	}
	if fi.Mode().Type() != fs.ModeSocket {
		return fmt.Errorf("socket %q is not a Unix domain socket", socket)
	}
	return nil
}

// newTransport returns the transport of a FileServer's requests, with up to
// maxConns idle connections, which connect to socket unless it is empty.
func newTransport(socket string, maxConns int) *http.Transport {
	t := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConnsPerHost: maxConns,
		// Disable HTTP/2 for performance, as the GCS checkpoint gofer does.
		TLSNextProto: make(map[string]func(string, *tls.Conn) http.RoundTripper),
	}
	if socket != "" {
		t.Proxy = nil
		var d net.Dialer
		t.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return d.DialContext(ctx, "unix", socket)
		}
	}
	return t
}

// retryPolicy bounds the requests of a FileServer.
type retryPolicy struct {
	maxAttempts int
	timeout     time.Duration
	bandwidth   uint64
}

// deadline returns the time that a request transferring n bytes may take,
// with its retries.
func (p retryPolicy) deadline(n uint64) time.Duration {
	return p.timeout + time.Duration(float64(n)/float64(p.bandwidth)*float64(time.Second))
}

// NewFileServer returns a new FileServer.
func NewFileServer(ctx context.Context, opts *FileServerOptions) (*FileServer, error) {
	o := *opts
	if len(o.Bucket) == 0 {
		return nil, fmt.Errorf("S3 bucket must be specified")
	}
	if o.MaxAttempts == 0 {
		o.MaxAttempts = defaultMaxAttempts
	}
	if o.RequestTimeout == 0 {
		o.RequestTimeout = defaultRequestTimeout
	}
	if o.MinRequestBandwidth == 0 {
		o.MinRequestBandwidth = defaultMinRequestBandwidth
	}
	if o.PagesFileReadBytes == 0 {
		o.PagesFileReadBytes = defaultPagesFileMaxReadBytes
	}
	if o.PagesFileReadParallel == 0 {
		o.PagesFileReadParallel = defaultPagesFileMaxReadParallel
	}
	if o.PagesFilePartBytes == 0 {
		o.PagesFilePartBytes = defaultPagesFilePartBytes
	}
	if o.PagesFileWriteParallel == 0 {
		o.PagesFileWriteParallel = defaultPagesFileMaxParallelParts
	}
	pageSize := uint64(os.Getpagesize())
	switch {
	case o.MaxAttempts < 0 || o.RequestTimeout < 0 || o.PagesFileReadParallel < 0 || o.PagesFileWriteParallel < 0:
		// Not %+v of o, which would print its credentials.
		return nil, fmt.Errorf("negative S3 options: max attempts %d, request timeout %v, pages file read parallelism %d, write parallelism %d", o.MaxAttempts, o.RequestTimeout, o.PagesFileReadParallel, o.PagesFileWriteParallel)
	case o.PagesFileReadBytes%pageSize != 0:
		return nil, fmt.Errorf("pages file read size %d is not a multiple of the page size %d", o.PagesFileReadBytes, pageSize)
	case o.PagesFilePartBytes < minPartBytes || o.PagesFilePartBytes > maxPartBytes:
		return nil, fmt.Errorf("pages file part size %d is not between %d and %d", o.PagesFilePartBytes, minPartBytes, maxPartBytes)
	}

	if o.Socket != "" {
		if err := checkSocket(o.Socket, o.Endpoint); err != nil {
			return nil, err
		}
	}
	if len(o.CompressedPages) != 0 && (o.AllowCheckpointWrites || o.AllowFSCheckpointWrites) {
		return nil, fmt.Errorf("compressed pages files are read, and cannot be written: they are given to a FileServer that reads checkpoints only")
	}
	compressed := make(map[string]*compressedFile, len(o.CompressedPages))
	for path, c := range o.CompressedPages {
		if _, layerFile, ok := checkpointimage.ParseLayerPath(path); path != checkpointfiles.PagesFileName && (!ok || layerFile != checkpointfiles.PagesFileName) {
			return nil, fmt.Errorf("%q, said to be stored compressed, is not a pages file", path)
		}
		if c.Size <= 0 || c.SeekTableBytes < seekableHeaderBytes+seekableFooterBytes || c.StoredSize <= c.SeekTableBytes {
			return nil, fmt.Errorf("compressed pages file %q of %d bytes, stored in %d with a seek table of %d: it must hold some, in frames before its seek table", path, c.Size, c.StoredSize, c.SeekTableBytes)
		}
		f, err := newCompressedFile(c)
		if err != nil {
			return nil, fmt.Errorf("compressed pages file %q: %w", path, err)
		}
		compressed[path] = f
	}

	var urls *urlSource
	if o.URLsFile != "" {
		if o.Credentials != nil || o.SharedCredentialsFile != "" || o.Profile != "" {
			return nil, fmt.Errorf("URLs cannot be given with credentials, a credentials file or a profile: they are presigned")
		}
		if o.AllowCheckpointWrites || o.AllowFSCheckpointWrites {
			return nil, fmt.Errorf("URLs read files, which cannot be written by them")
		}
		urls = &urlSource{path: o.URLsFile}
		if err := urls.load(); err != nil {
			return nil, err
		}
	}

	if o.SharedCredentialsFile != "" {
		fi, err := os.Stat(o.SharedCredentialsFile)
		if err != nil {
			return nil, fmt.Errorf("credentials file: %w", err)
		}
		if err := CheckFileMode(o.SharedCredentialsFile, fi, true /* secret */); err != nil {
			return nil, err
		}
	}

	maxConns := manifestFileMaxReadParallel + 2*miscFileMaxReadParallel + o.PagesFileReadParallel
	maxConns = max(maxConns, 2*miscFileMaxParallelParts+o.PagesFileWriteParallel)
	cfgOpts := []func(*config.LoadOptions) error{
		config.WithRetryer(func() aws.Retryer {
			return retry.NewStandard(func(so *retry.StandardOptions) {
				so.MaxAttempts = o.MaxAttempts
				so.MaxBackoff = retryMaxBackoff
				// Without the SDK's client-wide quota of retries, which
				// would fail every read of a restore after a burst of
				// errors, however briefly the store failed.
				so.RateLimiter = ratelimit.None
			})
		}),
		config.WithHTTPClient(&http.Client{Transport: newTransport(o.Socket, maxConns)}),
		// Checksums of whole objects cannot check ranged reads, and stores
		// other than AWS do not all accept the trailing checksums of
		// uploads; checkpoint images carry their own.
		config.WithRequestChecksumCalculation(aws.RequestChecksumCalculationWhenRequired),
		config.WithResponseChecksumValidation(aws.ResponseChecksumValidationWhenRequired),
	}
	if o.Region != "" {
		cfgOpts = append(cfgOpts, config.WithRegion(o.Region))
	}
	switch {
	case urls != nil:
		// Anonymous credentials sign nothing: the URLs are signed.
		cfgOpts = append(cfgOpts, config.WithCredentialsProvider(aws.AnonymousCredentials{}))
	case o.Credentials != nil:
		cfgOpts = append(cfgOpts, config.WithCredentialsProvider(o.Credentials))
	}
	if o.SharedCredentialsFile != "" {
		cfgOpts = append(cfgOpts, config.WithSharedCredentialsFiles([]string{o.SharedCredentialsFile}))
	}
	if o.Profile != "" {
		cfgOpts = append(cfgOpts, config.WithSharedConfigProfile(o.Profile))
	}
	cfg, err := config.LoadDefaultConfig(ctx, cfgOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to load the AWS SDK's configuration: %w", err)
	}
	if cfg.Region == "" && (o.Endpoint != "" || urls != nil) {
		cfg.Region = defaultRegion
	}
	client := s3.NewFromConfig(cfg, func(so *s3.Options) {
		if o.Endpoint != "" {
			so.BaseEndpoint = aws.String(o.Endpoint)
		}
		so.UsePathStyle = o.UsePathStyle
	})

	ctx, cancel := context.WithCancelCause(ctx)
	s := &FileServer{
		ctx:    ctx,
		cancel: cancel,
		client: client,
		opts:   o,
		retry: retryPolicy{
			maxAttempts: o.MaxAttempts,
			timeout:     o.RequestTimeout,
			bandwidth:   o.MinRequestBandwidth,
		},
		urls:       urls,
		compressed: compressed,
	}
	if len(compressed) != 0 {
		s.decoding = make(chan struct{}, decodingCPUs())
	}
	if o.ServedFile != "" {
		s.served = newServedBytes(o.ServedFile)
	}
	if o.CacheDir != nil {
		s.cache = newPagesCache(s, o.CacheDir)
	}
	return s, nil
}

// CheckFileMode returns an error unless the file described by fi, named name,
// is owned by root or by the current user, may be written by no one else, and,
// if secret (it holds credentials), may be read by no one else. Users who may
// write an options file choose where checkpoints, which hold the memory of a
// sandbox, are written and read from; users who may read credentials can use
// them. As ssh does with private keys, the checkpoint gofer refuses such files
// rather than warn about them in logs that no one reads.
func CheckFileMode(name string, fi fs.FileInfo, secret bool) error {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("%s: unknown owner", name)
	}
	return checkFileMode(name, fi.Mode().Perm(), st.Uid, uint32(os.Geteuid()), secret)
}

// checkFileMode implements CheckFileMode for a file with permissions perm and
// owner owner, checked for user euid.
func checkFileMode(name string, perm fs.FileMode, owner, euid uint32, secret bool) error {
	switch {
	case owner != 0 && owner != euid:
		return fmt.Errorf("%s is owned by user %d, neither root nor the checkpoint gofer's user %d", name, owner, euid)
	case perm&0o022 != 0:
		return fmt.Errorf("%s may be written by users other than its owner (mode %#o); make it writable by its owner only, e.g. with chmod 600", name, perm)
	case secret && perm&0o044 != 0:
		return fmt.Errorf("%s holds credentials but may be read by users other than its owner (mode %#o); make it readable by its owner only, e.g. with chmod 600", name, perm)
	}
	return nil
}

// Cancel implements stateipc.Canceler.Cancel: it ends the FileServer's GETs
// and uploads, and the waits of the pages file's reads for a store that is
// away (FileServerOptions.PagesRetryWhileRunning), as Destroy does.
func (s *FileServer) Cancel() {
	s.cancel(fmt.Errorf("context canceled by s3.FileServer.Cancel"))
}

// Destroy implements stateipc.AsyncFileServerImpl.Destroy.
func (s *FileServer) Destroy() {
	s.cancel(fmt.Errorf("context canceled by s3.FileServer.Destroy"))
	if s.cache != nil {
		s.cache.close()
	}
	if s.served != nil {
		s.served.close()
	}
}

// getObject asks the store for the object obj, which holds the file at path,
// as in says: at the file's URL where the FileServer reads by URLs
// (FileServerOptions.URLsFile), which a file read has (see OpenRead).
func (s *FileServer) getObject(ctx context.Context, path string, obj object, in *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if s.urls == nil {
		return s.client.GetObject(ctx, in, optFns...)
	}
	u, ok := s.urls.get(path)
	if !ok {
		return nil, fmt.Errorf("%s has no URL", obj)
	}
	out, err := s.client.GetObject(ctx, in, append(optFns, byURL(u))...)
	// A refused URL is asked again once, at the URL the file holds now, if
	// the host has signed it again since: a URL whose time ran out as the
	// store was away, say. Otherwise the refusal is final.
	if refused(err) && s.urls.reloadIfChanged() {
		if u, ok = s.urls.get(path); ok {
			out, err = s.client.GetObject(ctx, in, append(optFns, byURL(u))...)
		}
	}
	return out, err
}

// CacheStatus implements stateipc.CacheReporter.CacheStatus: the cache of the
// pages files read, completed, or its zero value if there is none.
func (s *FileServer) CacheStatus() stateipc.CacheStatus {
	if s.cache == nil {
		return stateipc.CacheStatus{}
	}
	return s.cache.CacheStatus()
}

// OpenRead implements stateipc.AsyncFileServerImpl.OpenRead.
func (s *FileServer) OpenRead(path string) (stateio.AsyncReader, error) {
	// Files other than the pages file are read using stateio.BufReader, which
	// doesn't use MaxRanges > 1.
	// The layers of an image (see checkpointimage.LayerPath) are read as its
	// pages metadata and pages files are.
	name := path
	if _, layerFile, ok := checkpointimage.ParseLayerPath(path); ok && (layerFile == checkpointfiles.PagesMetadataFileName || layerFile == checkpointfiles.PagesFileName) {
		name = layerFile
	}
	var (
		allowed      bool
		maxReadBytes uint64
		maxRanges    = 1
		maxParallel  int
		whileRunning bool
	)
	switch name {
	case checkpointfiles.StateFileName:
		allowed = s.opts.AllowCheckpointReads
		maxReadBytes, maxParallel = miscFileMaxReadBytes, miscFileMaxReadParallel
	case checkpointfiles.FSCheckpointManifestFileName:
		allowed = s.opts.AllowFSCheckpointReads
		maxReadBytes, maxParallel = manifestFileMaxReadBytes, manifestFileMaxReadParallel
	case checkpointfiles.FSCheckpointMultiTarFileName:
		allowed = s.opts.AllowFSCheckpointReads
		maxReadBytes, maxParallel = miscFileMaxReadBytes, miscFileMaxReadParallel
	case checkpointfiles.PagesMetadataFileName:
		allowed = s.opts.AllowCheckpointReads || s.opts.AllowFSCheckpointReads
		maxReadBytes, maxParallel = miscFileMaxReadBytes, miscFileMaxReadParallel
	case checkpointfiles.PagesFileName:
		allowed = s.opts.AllowCheckpointReads || s.opts.AllowFSCheckpointReads
		// Provision one range per page, which is the most that
		// pgalloc.MemoryFile restore can require. Since Reader doesn't (can't)
		// use readv, we aren't subject to UIO_MAXIOV.
		maxReadBytes, maxParallel = s.opts.PagesFileReadBytes, s.opts.PagesFileReadParallel
		maxRanges = int(maxReadBytes / uint64(os.Getpagesize()))
		whileRunning = s.opts.PagesRetryWhileRunning
	default:
		log.Warningf("s3.FileServer.OpenRead: unknown path %q", path)
		return nil, fs.ErrPermission
	}
	if !allowed {
		log.Warningf("s3.FileServer.OpenRead: attempted to open %q, which this checkpoint gofer may not read", path)
		return nil, fs.ErrPermission
	}
	if s.urls != nil && !s.urls.has(path) {
		log.Warningf("s3.FileServer.OpenRead: attempted to open %q, which this checkpoint gofer has no URL of", path)
		return nil, fs.ErrPermission
	}
	obj := s.object(path)
	log.Infof("Opening %s for reading", obj)
	r := newReader(s.ctx, s, path, obj, s.retry, whileRunning, maxReadBytes, maxRanges, maxParallel)
	if name == checkpointfiles.PagesFileName {
		r.served = s.served
	}
	r.etag = s.opts.ETags[path]
	if s.cache != nil && name == checkpointfiles.PagesFileName {
		r.cache, r.cacheFile = s.cache, s.cache.file(path)
	}
	r.trace = s.opts.Trace && path == checkpointfiles.PagesFileName
	if f := s.compressed[path]; f != nil {
		r.readFramesOf(f)
	}
	return r, nil
}

// OpenWrite implements stateipc.AsyncFileServerImpl.OpenWrite.
func (s *FileServer) OpenWrite(path string) (stateio.AsyncWriter, error) {
	// Files other than the pages file are written using stateio.BufWriter,
	// which doesn't use MaxRanges > 1.
	var (
		allowed          bool
		maxWriteBytes    uint64
		maxRanges        = 1
		maxParallel      int
		partBytes        = miscFilePartBytes
		maxParallelParts = miscFileMaxParallelParts
	)
	switch path {
	case checkpointfiles.StateFileName:
		allowed = s.opts.AllowCheckpointWrites
		maxWriteBytes, maxParallel = miscFileMaxWriteBytes, miscFileMaxWriteParallel
	case checkpointfiles.FSCheckpointManifestFileName:
		allowed = s.opts.AllowFSCheckpointWrites
		maxWriteBytes, maxParallel = manifestFileMaxWriteBytes, manifestFileMaxWriteParallel
	case checkpointfiles.FSCheckpointMultiTarFileName:
		allowed = s.opts.AllowFSCheckpointWrites
		maxWriteBytes, maxParallel = miscFileMaxWriteBytes, miscFileMaxWriteParallel
	case checkpointfiles.PagesMetadataFileName:
		allowed = s.opts.AllowCheckpointWrites || s.opts.AllowFSCheckpointWrites
		maxWriteBytes, maxParallel = miscFileMaxWriteBytes, miscFileMaxWriteParallel
	case checkpointfiles.PagesFileName:
		allowed = s.opts.AllowCheckpointWrites || s.opts.AllowFSCheckpointWrites
		// Provision one range per page, which is the most that
		// pgalloc.MemoryFile saving can require. Since Writer doesn't (can't)
		// use writev, we aren't subject to UIO_MAXIOV.
		maxWriteBytes, maxParallel = pagesFileMaxWriteBytes, pagesFileMaxWriteParallel
		maxRanges = int(maxWriteBytes / uint64(os.Getpagesize()))
		partBytes, maxParallelParts = s.opts.PagesFilePartBytes, s.opts.PagesFileWriteParallel
	default:
		log.Warningf("s3.FileServer.OpenWrite: unknown path %q", path)
		return nil, fs.ErrPermission
	}
	if !allowed {
		log.Warningf("s3.FileServer.OpenWrite: attempted to open %q, which this checkpoint gofer may not write", path)
		return nil, fs.ErrPermission
	}

	obj := s.object(path)
	log.Infof("Opening %s for writing", obj)
	return newWriter(s.ctx, s.client, obj, s.retry, maxWriteBytes, maxRanges, maxParallel, partBytes, maxParallelParts), nil
}

// object returns the object holding the file at path: for a pages file stored
// compressed, the one with compressedPagesSuffix.
func (s *FileServer) object(path string) object {
	var suffix string
	if s.compressed[path] != nil {
		suffix = compressedPagesSuffix
	}
	if d, name, ok := checkpointimage.ParseLayerPath(path); ok && s.opts.LayersPrefix != "" {
		return object{bucket: s.opts.Bucket, key: s.opts.LayersPrefix + d.String() + "/" + name + suffix}
	}
	return object{bucket: s.opts.Bucket, key: s.opts.ObjectPrefix + path + suffix}
}

// object identifies an object.
type object struct {
	bucket string
	key    string
}

// String implements fmt.Stringer.String.
func (o object) String() string {
	return fmt.Sprintf("s3://%s/%s", o.bucket, o.key)
}
