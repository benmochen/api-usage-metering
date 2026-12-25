package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const apiKeyPrefix = "mc_live_"

var ErrInvalidAPIKey = errors.New("invalid or revoked api key")

// HashAPIKey returns the SHA-256 hex digest of a raw Bearer API key.
func HashAPIKey(rawKey string) string {
	sum := sha256.Sum256([]byte(rawKey))
	return hex.EncodeToString(sum[:])
}

// CreateAPIKey generates a cryptographically random `mc_live_...` key,
// stores ONLY its SHA-256 hash in `api_keys`, and returns the plaintext key once.
func (s *Store) CreateAPIKey(ctx context.Context, tenantID string) (string, error) {
	if tenantID == "" {
		return "", ErrInvalidRequest
	}

	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate api key entropy: %w", err)
	}
	rawKey := apiKeyPrefix + hex.EncodeToString(buf)
	keyHash := HashAPIKey(rawKey)
	prefix := rawKey[:len(apiKeyPrefix)+8]

	_, err := s.pool.Exec(ctx,
		`INSERT INTO api_keys (tenant_id, key_hash, key_prefix)
		 VALUES ($1, $2, $3)`,
		tenantID, keyHash, prefix,
	)
	if err != nil {
		return "", fmt.Errorf("insert api key: %w", err)
	}
	return rawKey, nil
}

// LookupTenantByAPIKeyHash resolves an active (non-revoked) key_hash to its tenant_id.
func (s *Store) LookupTenantByAPIKeyHash(ctx context.Context, keyHash string) (string, error) {
	if keyHash == "" {
		return "", ErrInvalidAPIKey
	}

	var tenantID string
	err := s.pool.QueryRow(ctx,
		`SELECT tenant_id
		   FROM api_keys
		  WHERE key_hash = $1 AND revoked_at IS NULL`,
		keyHash,
	).Scan(&tenantID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", ErrInvalidAPIKey
		}
		return "", fmt.Errorf("lookup api key hash: %w", err)
	}
	return tenantID, nil
}
