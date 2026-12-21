package cluster

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
	"jlite/internal/engine"
)

// Only operate on a completed export. Never walk a live database set.
// Deterministic tar headers let retries compare previously published frames.
const maxBootstrapEntries = 65536

func validBootstrapPath(name string) bool {
	return name != "." && fs.ValidPath(name) && len(name) <= 4096 &&
		!strings.ContainsAny(name, "\\\x00") && filepath.IsLocal(name)
}

func packBootstrap(ctx context.Context, dir string, file *os.File) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	w := tar.NewWriter(file)
	entries := 0
	err = fs.WalkDir(root.FS(), ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || name == "." {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		entries++
		if entries > maxBootstrapEntries || !validBootstrapPath(name) {
			return errTransfer
		}
		if d.IsDir() {
			return w.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeDir, Mode: 0700})
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errTransfer
		}
		if err := w.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0600, Size: info.Size()}); err != nil {
			return err
		}
		f, err := root.Open(filepath.FromSlash(name))
		if err != nil {
			return err
		}
		_, err = io.Copy(w, f)
		return errors.Join(err, f.Close())
	})
	if err != nil {
		return err
	}
	if entries == 0 {
		return errTransfer
	}
	return w.Close()
}

// publishBootstrap uploads an export of any size. The stream grows to hold it
// beside the generation it replaces; receivers bound what they accept.
func (id transferID) publishBootstrap(ctx context.Context, js jetstream.JetStream, stream jetstream.Stream, previous uint64, export, staging string) (uint64, error) {
	if !id.bootstrap {
		return previous, errTransfer
	}
	f, err := os.CreateTemp(staging, "upload-*")
	if err != nil {
		return previous, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err := packBootstrap(ctx, export, f); err != nil {
		return previous, err
	}
	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return previous, err
	}
	if err = id.reserve(ctx, js, stream, size); err != nil {
		return previous, err
	}
	return id.publish(ctx, js, stream, previous, f, math.MaxInt64)
}

// frameOverhead covers the broker's per-message framing in stored bytes.
const frameOverhead = 256

// reserve raises the stream's byte limit, if needed, so size payload bytes
// fit after the messages it already holds.
func (id transferID) reserve(ctx context.Context, js jetstream.JetStream, stream jetstream.Stream, size int64) error {
	prefix, err := id.prefix()
	if err != nil {
		return err
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return err
	}
	frames := max(1, (size+transferChunk-1)/transferChunk)
	need := int64(info.State.Bytes) + size + frames*int64(len(id.subject())+len(prefix)+16+sha256.Size+frameOverhead)
	cfg := info.Config
	if cfg.MaxBytes >= need {
		return nil
	}
	cfg.MaxBytes = need
	_, err = js.UpdateStream(ctx, cfg)
	return err
}

// stageBootstrap verifies the complete transfer before extraction. The
// returned private directory belongs to the caller and is never activated here.
func (id transferID) stageBootstrap(ctx context.Context, stream jetstream.Stream, previous uint64, staging string, limit int64) (string, uint64, error) {
	if !id.bootstrap {
		return "", previous, errTransfer
	}
	f, err := os.CreateTemp(staging, "download-*")
	if err != nil {
		return "", previous, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	end, err := id.fetch(ctx, stream, previous, f, limit)
	if err != nil {
		return "", previous, err
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return "", previous, err
	}
	dir, err := os.MkdirTemp(staging, "bootstrap-*")
	if err != nil {
		return "", previous, err
	}
	if err := extractBootstrap(ctx, dir, f, limit); err != nil {
		return "", previous, errors.Join(err, os.RemoveAll(dir))
	}
	return dir, end, nil
}

func extractBootstrap(ctx context.Context, dir string, src io.Reader, remaining int64) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	bounded := &io.LimitedReader{R: src, N: remaining}
	r := tar.NewReader(bounded)
	for count := 0; ; count++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		before := bounded.N
		h, err := r.Next()
		if err == io.EOF {
			// archive/tar accepts missing trailers. Require both zero blocks
			// written by packBootstrap even after a complete final file.
			if count == 0 || before-bounded.N < 1024 {
				return errTransfer
			}
			if n, err := io.CopyN(io.Discard, src, 1); n != 0 || err != io.EOF {
				return errTransfer
			}
			return engine.SyncDir(dir)
		}
		if err != nil {
			return err
		}
		if count >= maxBootstrapEntries || !validBootstrapPath(h.Name) || h.Size < 0 || h.Size > remaining {
			return errTransfer
		}
		name := filepath.FromSlash(h.Name)
		switch h.Typeflag {
		case tar.TypeDir:
			if h.Size != 0 {
				return errTransfer
			}
			if err := root.Mkdir(name, 0700); err != nil {
				return err
			}
		case tar.TypeReg:
			f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return err
			}
			_, err = io.CopyN(f, r, h.Size)
			if err == nil {
				err = f.Sync()
			}
			if err = errors.Join(err, f.Close()); err != nil {
				return err
			}
			remaining -= h.Size
		default:
			return errTransfer
		}
	}
}
