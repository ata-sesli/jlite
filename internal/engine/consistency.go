package engine

import (
	"encoding/base64"
	"errors"
	"strconv"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

func requestKey(r jlite.WriteRequest) string {
	if r.RequestEpoch == 0 {
		return r.RequestID
	}
	// Valid client IDs cannot contain a dot. Epoch zero retains the original keys.
	return strconv.FormatUint(r.RequestEpoch, 10) + "." + r.RequestID
}

// TokenError marks a failure to read a commit token on an invalidated or
// mismatched history as ErrObsoleteHistory.
func TokenError(err error) error {
	var ze *zova.Error
	if errors.As(err, &ze) {
		switch ze.Status {
		case zova.StatusReplicationHistoryInvalidated, zova.StatusReplicationHistoryDiscontinuity, zova.StatusReplicationHistoryMismatch:
			return errors.Join(jlite.ErrObsoleteHistory, err)
		}
	}
	return err
}

// ParseToken decodes a commit token from its base64url form.
func ParseToken(s string) (zova.CommitToken, error) {
	if len(s) != base64.RawURLEncoding.EncodedLen(zova.CommitTokenLen) {
		return zova.CommitToken{}, jlite.ErrInvalidRequest
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(s)
	if err != nil {
		return zova.CommitToken{}, jlite.ErrInvalidRequest
	}
	t, err := zova.CommitTokenFromBytes(raw)
	if err != nil {
		return t, errors.Join(jlite.ErrInvalidRequest, err)
	}
	return t, nil
}

// DecodeToken returns the position an encoded commit token names.
func DecodeToken(s string) (zova.ReplicationPosition, error) {
	t, err := ParseToken(s)
	if err != nil {
		return zova.ReplicationPosition{}, err
	}
	return t.Position()
}
