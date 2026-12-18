package jlite

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// A successor placement carries the grant that bound it to its
// predecessor's terminal record. Revision is that record's revision and Cut
// its final confirmed position; History is the successor's new history.
type successorGrant struct {
	Revision, Epoch                   uint64
	Node, Identity, Database, History string
	Source, Cut                       string
}

func successorAssignment(p Placement, target string) Assignment {
	a := p.Assignment
	a.Owner = target
	a.Replicas = slices.DeleteFunc(slices.Clone(a.Replicas), func(node string) bool { return node == target })
	return a
}

// Never substitute a fresh main.zova for the verified promoted generation.
func (c *controller) promotedPath(p Placement, base string) (path string, err error) {
	s, err := prepareSQL(c.db, "SELECT generation FROM promotion_work WHERE namespace=? AND revision=? AND database_id=?", p.Namespace, int64(p.Grant.Revision), p.Grant.Database)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step != zova.StepRow {
		return "", errors.Join(err, ErrIdentityMismatch)
	}
	generation, ok, err := s.ColumnText(0)
	if err != nil || !ok || !strings.HasPrefix(generation, ".generation-") || filepath.Base(generation) != generation {
		return "", errors.Join(err, ErrIdentityMismatch)
	}
	path = filepath.Join(filepath.Dir(base), generation, filepath.Base(base))
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.Join(err, ErrIdentityMismatch)
	}
	return path, nil
}
