// Package cas is the content-addressed blob store. Blobs are addressed by
// SHA-256, stored in per-node directories, and transferred peer-to-peer over
// the best available link. The store exposes an HTTP handler for fetch/put
// and a client that pulls from the fastest reachable holder.
package cas

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/parithosh-varma/weave/internal/state"
)

type Store struct {
	dir string
	mu  sync.Mutex
	// local write cache of in-progress keys
}

func New(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &Store{dir: dir}, nil
}

func Hash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (s *Store) Path(hash string) string {
	// Two-level shard to keep directories small.
	if len(hash) >= 4 {
		return filepath.Join(s.dir, hash[:2], hash[2:4], hash)
	}
	return filepath.Join(s.dir, hash)
}

func (s *Store) Has(hash string) bool {
	fi, err := os.Stat(s.Path(hash))
	return err == nil && fi.Size() > 0
}

func (s *Store) Size(hash string) int64 {
	fi, err := os.Stat(s.Path(hash))
	if err != nil {
		return -1
	}
	return fi.Size()
}

// Put stores data under its SHA-256. Returns the hash. Content is verified.
func (s *Store) Put(data []byte) (string, error) {
	h := Hash(data)
	return h, s.PutFile(h, data)
}

func (s *Store) PutFile(hash string, data []byte) error {
	p := s.Path(hash)
	if s.Has(hash) {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	tmp := p + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, p); err != nil {
		return err
	}
	return nil
}

// Open returns a reader for a local blob.
func (s *Store) Open(hash string) (*os.File, error) {
	return os.Open(s.Path(hash))
}

// StreamPut writes an incoming stream to the store under the given hash and
// verifies the digest. The hash is embedded in the path so a partial file can
// never be served: we only rename after success.
func (s *Store) StreamPut(hash string, r io.Reader) (int64, error) {
	if s.Has(hash) {
		// drain to count
		n, err := io.Copy(io.Discard, r)
		return n, err
	}
	p := s.Path(hash)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return 0, err
	}
	tmp := p + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return 0, err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), r)
	if err != nil {
		f.Close()
		os.Remove(tmp)
		return n, err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return n, err
	}
	if hex.EncodeToString(h.Sum(nil)) != hash {
		os.Remove(tmp)
		return n, errors.New("blob digest mismatch: corrupted transfer")
	}
	return n, os.Rename(tmp, p)
}

// Handler serves GET/PUT for blobs. GET supports Range. PUT expects the hash
// in the URL path and verifies the digest.
func (s *Store) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/internal/blob/", func(w http.ResponseWriter, r *http.Request) {
		hash := strings.TrimPrefix(r.URL.Path, "/internal/blob/")
		if len(hash) != 64 || !isHex(hash) {
			http.Error(w, "bad blob hash", 400)
			return
		}
		switch r.Method {
		case http.MethodGet:
			http.ServeFile(w, r, s.Path(hash))
		case http.MethodPut:
			n, err := s.StreamPut(hash, r.Body)
			if err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			fmt.Fprintf(w, `{"ok":true,"bytes":%d}`, n)
		case http.MethodHead:
			if s.Has(hash) {
				w.Header().Set("X-Blob-Size", fmt.Sprint(s.Size(hash)))
				w.WriteHeader(200)
			} else {
				w.WriteHeader(404)
			}
		default:
			w.WriteHeader(405)
		}
	})
	return mux
}

func isHex(s string) bool {
	for _, c := range s {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// Client fetches blobs over the peer transport. holder is a node ID.
type Client struct {
	HTTP func(nodeID string) *http.Client
}

// Fetch downloads hash from node into the local store. It is idempotent.
func (c *Client) Fetch(nodeID, hash string, dest *Store, progress func(done, total int64)) error {
	if dest.Has(hash) {
		return nil
	}
	url := "http://weave.internal/internal/blob/" + hash
	resp, err := c.HTTP(nodeID).Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == 404 {
		return fmt.Errorf("blob %s not on node", hash[:12])
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("fetch %s: HTTP %d", hash[:12], resp.StatusCode)
	}
	n, err := dest.StreamPut(hash, resp.Body)
	if err != nil {
		return err
	}
	if progress != nil {
		progress(n, n)
	}
	return nil
}

// Register registers a set of local files into the store and returns refs.
// Files are assumed already present; this avoids re-reading when the caller
// knows sizes.
func (s *Store) RegisterLocal(paths []string) ([]state.BlobRef, error) {
	var refs []state.BlobRef
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			return nil, err
		}
		h := sha256.New()
		n, err := io.Copy(h, f)
		f.Close()
		if err != nil {
			return nil, err
		}
		hash := hex.EncodeToString(h.Sum(nil))
		if !s.Has(hash) {
			if err := s.addFromPath(hash, p); err != nil {
				return nil, err
			}
		}
		refs = append(refs, state.BlobRef{Hash: hash, Size: n, Name: filepath.Base(p)})
	}
	return refs, nil
}

func (s *Store) addFromPath(hash, src string) error {
	// hardlink if possible, else copy
	p := s.Path(hash)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	if err := os.Link(src, p); err == nil {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(p+".tmp", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(p + ".tmp")
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Rename(p+".tmp", p)
}

// ListAll returns every blob hash currently present.
func (s *Store) ListAll() []string {
	var out []string
	_ = filepath.Walk(s.dir, func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && len(filepath.Base(p)) == 64 {
			out = append(out, filepath.Base(p))
		}
		return nil
	})
	return out
}
