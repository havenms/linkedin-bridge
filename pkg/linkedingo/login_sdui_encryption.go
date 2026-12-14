// mautrix-linkedin - A Matrix-LinkedIn puppeting bridge.
// Copyright (C) 2026 Nick Mills-Barrett
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package linkedingo

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// The password input component names the scheme with a lowercase version suffix,
// while the authenticate payload echoes it with an uppercase one (_V2).
const (
	passwordEncryptionSchemeV1 = "EncryptionScheme_AES_GCM_RSA_2048_OAEP_SHA256_v1"
	passwordEncryptionSchemeV2 = "EncryptionScheme_AES_GCM_RSA_2048_OAEP_SHA256_v2"

	passwordEncryptionDataType = "proto.sdui.components.core.encryption.PasswordEncryptionData"
)

// passwordEncryption is the server-issued material from the PasswordEncryptionData
// of a password input. When it is present, the web client encrypts the password
// with it instead of the rsaPublicKey/encryptionSalt token.
type passwordEncryption struct {
	Scheme       string
	PublicKey    string
	Nonce        string
	NonceCreated int64
	HasCreated   bool
}

// findPasswordEncryptions collects PasswordEncryptionData by the state key of the input it is attached to.
func findPasswordEncryptions(value any, found map[string]*passwordEncryption, depth int) {
	if depth > 100 {
		return
	}
	switch value := value.(type) {
	case map[string]any:
		data := object(value["passwordEncryptionData"])
		stateKey := object(object(object(value["valueStateKey"])["key"])["value"])
		if data != nil && stateKey["$case"] == "id" {
			key, _ := stateKey["id"].(string)
			if _, ok := found[key]; key != "" && !ok {
				found[key] = parsePasswordEncryption(data)
			}
		}
		for _, child := range value {
			findPasswordEncryptions(child, found, depth+1)
		}
	case []any:
		for _, child := range value {
			findPasswordEncryptions(child, found, depth+1)
		}
	}
}

// parsePasswordEncryption never returns nil: unusable material must fail the
// login later rather than silently fall back to the older token.
func parsePasswordEncryption(data map[string]any) *passwordEncryption {
	result := &passwordEncryption{}
	if data["$type"] != passwordEncryptionDataType {
		return result
	}
	result.Scheme, _ = data["encryptionScheme"].(string)
	result.PublicKey, _ = literalExpression(data["publicKey"], "stringValue").(string)
	result.Nonce, _ = literalExpression(data["nonce"], "stringValue").(string)
	result.NonceCreated, result.HasCreated = parseLoginInt64(literalExpression(data["nonceCreationTimestamp"], "signedLongValue"))
	return result
}

func literalExpression(value any, valueCase string) any {
	expression := object(object(value)["expression"])
	if expression["$case"] != valueCase {
		return nil
	}
	return expression[valueCase]
}

func parseLoginInt64(value any) (int64, bool) {
	switch value := value.(type) {
	case string:
		// React Flight encodes BigInt values as "$n<digits>".
		parsed, err := strconv.ParseInt(strings.TrimPrefix(value, "$n"), 10, 64)
		return parsed, err == nil
	case float64:
		if value == float64(int64(value)) {
			return int64(value), true
		}
	}
	return 0, false
}

// checkPayload rejects material that disagrees with what the authenticate
// payload will send back to the server.
func (e *passwordEncryption) checkPayload(payload map[string]any) error {
	scheme, hasScheme := payload["passwordEncryptionScheme"].(string)
	if e == nil {
		if hasScheme {
			return fmt.Errorf("%w: password encryption data was not found", errUnsupportedLoginEncryption)
		}
		return nil
	}
	if hasScheme && !strings.EqualFold(scheme, e.Scheme) {
		return fmt.Errorf("%w: password encryption scheme mismatch", errUnsupportedLoginEncryption)
	}
	if nonce, ok := payload["passwordEncryptionNonce"].(string); ok && nonce != e.Nonce {
		return fmt.Errorf("%w: password encryption nonce mismatch", errUnsupportedLoginEncryption)
	}
	if raw, ok := payload["passwordEncryptionNonceCreationTimestamp"]; ok {
		if created, ok := parseLoginInt64(raw); !ok || !e.HasCreated || created != e.NonceCreated {
			return fmt.Errorf("%w: password encryption nonce timestamp mismatch", errUnsupportedLoginEncryption)
		}
	}
	return nil
}

// encrypt mirrors LinkedIn's web client. A random AES-256-GCM key encrypts the
// password, prefixed for v2 with the big-endian nonce creation timestamp, under
// the server nonce. RSA-OAEP-SHA256 wraps the AES key. The token is the RSA
// ciphertext followed by the GCM ciphertext and tag, in padded base64 for v2
// and unpadded base64url for v1.
func (e *passwordEncryption) encrypt(value string) (string, error) {
	if e == nil {
		return "", errUnsupportedLoginEncryption
	}
	v2 := strings.EqualFold(e.Scheme, passwordEncryptionSchemeV2)
	if !v2 && !strings.EqualFold(e.Scheme, passwordEncryptionSchemeV1) {
		return "", fmt.Errorf("%w: unknown password encryption scheme %q", errUnsupportedLoginEncryption, e.Scheme)
	} else if e.PublicKey == "" || e.Nonce == "" || (v2 && !e.HasCreated) {
		return "", fmt.Errorf("%w: incomplete password encryption data", errUnsupportedLoginEncryption)
	}
	der, err := decodeLoginBase64(e.PublicKey, false)
	if err != nil {
		return "", fmt.Errorf("%w: failed to decode public key: %w", errUnsupportedLoginEncryption, err)
	}
	parsed, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return "", fmt.Errorf("%w: failed to parse pkix: %w", errUnsupportedLoginEncryption, err)
	}
	key, ok := parsed.(*rsa.PublicKey)
	if !ok || key.N.BitLen() != 2048 {
		return "", fmt.Errorf("%w: unexpected bit length", errUnsupportedLoginEncryption)
	}
	nonce, err := decodeLoginBase64(e.Nonce, !v2)
	if err != nil {
		return "", fmt.Errorf("%w: failed to decode nonce: %w", errUnsupportedLoginEncryption, err)
	} else if len(nonce) != 12 {
		return "", fmt.Errorf("%w: unexpected nonce length %d", errUnsupportedLoginEncryption, len(nonce))
	}

	plaintext := []byte(value)
	if v2 {
		plaintext = binary.BigEndian.AppendUint64(make([]byte, 0, 8+len(value)), uint64(e.NonceCreated))
		plaintext = append(plaintext, value...)
	}
	aesKey := make([]byte, 32)
	if _, err = rand.Read(aesKey); err != nil {
		return "", fmt.Errorf("%w: failed to generate key: %w", errUnsupportedLoginEncryption, err)
	}
	block, err := aes.NewCipher(aesKey)
	if err != nil {
		return "", fmt.Errorf("%w: failed to create cipher: %w", errUnsupportedLoginEncryption, err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("%w: failed to create gcm: %w", errUnsupportedLoginEncryption, err)
	}
	wrappedKey, err := rsa.EncryptOAEP(sha256.New(), rand.Reader, key, aesKey, nil)
	if err != nil {
		return "", fmt.Errorf("%w: failed to encrypt key: %w", errUnsupportedLoginEncryption, err)
	} else if len(wrappedKey) != 256 {
		return "", fmt.Errorf("%w: unexpected ciphertext length %d", errUnsupportedLoginEncryption, len(wrappedKey))
	}
	// Seal appends the GCM ciphertext and tag to the wrapped key.
	token := gcm.Seal(wrappedKey, nonce, plaintext, nil)
	if v2 {
		return base64.StdEncoding.EncodeToString(token), nil
	}
	return base64.RawURLEncoding.EncodeToString(token), nil
}

// decodeLoginBase64 accepts what the browser's atob accepts: whitespace and
// optional padding, plus the URL-safe alphabet where the client converts it.
func decodeLoginBase64(value string, urlSafe bool) ([]byte, error) {
	value = strings.Join(strings.Fields(value), "")
	if urlSafe {
		value = strings.NewReplacer("-", "+", "_", "/").Replace(value)
	}
	value = strings.TrimRight(value, "=")
	if value == "" {
		return nil, errors.New("empty value")
	}
	return base64.RawStdEncoding.DecodeString(value)
}
