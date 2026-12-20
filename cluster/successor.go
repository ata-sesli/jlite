package cluster

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
)

func successorAssignment(p jlite.Placement, target string) jlite.Assignment {
	a := p.Assignment
	a.Owner = target
	a.Replicas = slices.DeleteFunc(slices.Clone(a.Replicas), func(node string) bool { return node == target })
	return a
}

// Never substitute a fresh main.zova for the verified promoted generation.
func (c *controller) promotedPath(p jlite.Placement, base string) (path string, err error) {
	s, err := engine.PrepareSQL(c.db, "SELECT generation FROM promotion_work WHERE namespace=? AND revision=? AND database_id=?", p.Namespace, int64(p.Grant.Revision), p.Grant.Database)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step != zova.StepRow {
		return "", errors.Join(err, jlite.ErrIdentityMismatch)
	}
	generation, ok, err := s.ColumnText(0)
	if err != nil || !ok || !strings.HasPrefix(generation, ".generation-") || filepath.Base(generation) != generation {
		return "", errors.Join(err, jlite.ErrIdentityMismatch)
	}
	path = filepath.Join(filepath.Dir(base), generation, filepath.Base(base))
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.Join(err, jlite.ErrIdentityMismatch)
	}
	return path, nil
}
