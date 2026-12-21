//go:build !windows

package credential

import "errors"

func protect([]byte) ([]byte, error) {
	return nil, errors.New("persistent credential provisioning requires Windows DPAPI; configure credential_env through your process secret manager")
}
func unprotect(data []byte) ([]byte, error) { return protect(data) }
