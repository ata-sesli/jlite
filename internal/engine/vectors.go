package engine

import (
	"fmt"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

var vectorMetrics = map[string]zova.VectorMetric{"cosine": zova.VectorMetricCosine, "l2": zova.VectorMetricL2, "dot": zova.VectorMetricDot}

// applyVector applies one validated vector mutation.
func applyVector(v *zova.VectorStoreView, m jlite.Mutation) error {
	var err error
	switch m.Operation {
	case jlite.VectorCollectionCreate:
		opts := zova.VectorCollectionOptions{Dimensions: m.Dimensions, Metric: vectorMetrics[m.Metric], ElementType: zova.VectorElementTypeF32}
		if err = v.CreateVectorCollection(m.Collection, opts); ZovaStatus(err) == zova.StatusVectorCollectionExists {
			info, err := v.VectorCollectionInfo(m.Collection)
			if err != nil {
				return err
			}
			if info.Dimensions != opts.Dimensions || info.Metric != opts.Metric || info.ElementType != opts.ElementType {
				return fmt.Errorf("%w: collection %q exists with other options", jlite.ErrInvalidRequest, m.Collection)
			}
			return nil
		}
	case jlite.VectorCollectionDelete:
		if err = v.DeleteVectorCollection(m.Collection); ZovaStatus(err) == zova.StatusVectorCollectionNotFound {
			return nil
		}
	case jlite.VectorPut:
		err = v.PutVector(m.Collection, m.Key, zova.VectorValues{ElementType: zova.VectorElementTypeF32, F32: m.Vector})
	case jlite.VectorDelete:
		switch err = v.DeleteVector(m.Collection, m.Key); ZovaStatus(err) {
		case zova.StatusVectorNotFound, zova.StatusVectorCollectionNotFound:
			return nil
		}
	}
	return storeRejection(err)
}

// readVector serves a vector read. The store's position is read first, so
// what follows is at least that recent.
func readVector(db *zova.DB, r jlite.ReadRequest) (result jlite.ReadResult, err error) {
	st := jlite.StoreOf("vector", r.Store)
	view, err := db.StoreView(zova.StoreRoleVector, st.Name)
	if err != nil {
		return result, err
	}
	v, err := view.Vectors()
	if err != nil {
		return result, err
	}
	if result.AppliedSequence, err = MemberSequence(db, st); err != nil {
		return result, err
	}
	info, err := v.VectorCollectionInfo(r.Collection)
	if ZovaStatus(err) == zova.StatusVectorCollectionNotFound {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	result.Collection = &jlite.CollectionInfo{Dimensions: info.Dimensions, Vectors: info.VectorCount}
	for name, metric := range vectorMetrics {
		if metric == info.Metric {
			result.Collection.Metric = name
		}
	}
	if len(r.Vector) == 0 {
		vec, err := v.GetVector(r.Collection, r.Key)
		if ZovaStatus(err) == zova.StatusVectorNotFound {
			return result, nil
		}
		if err != nil {
			return result, err
		}
		result.Found, result.Vector = true, vec.Values.F32
		return result, nil
	}
	if len(r.Vector) != int(info.Dimensions) {
		return result, fmt.Errorf("%w: the query has %d dimensions, the collection %d", jlite.ErrInvalidRequest, len(r.Vector), info.Dimensions)
	}
	hits, err := v.SearchVectors(r.Collection, zova.VectorValues{ElementType: zova.VectorElementTypeF32, F32: r.Vector}, r.Limit)
	if err != nil {
		return result, storeRejection(err) // such as a zero query of a cosine collection
	}
	result.Found, result.Matches = true, make([]jlite.VectorMatch, len(hits))
	for i, h := range hits {
		result.Matches[i] = jlite.VectorMatch{ID: h.ID, Distance: h.Distance}
	}
	return result, nil
}
