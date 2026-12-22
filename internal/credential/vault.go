// Package credential supplies source-bound bearer tokens to the trusted broker.
// Secret bytes never enter project snapshots, prompts, command arguments or controls.
package credential

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"research-orchestrator/internal/model"
	"strings"
)

type Vault struct{ Root string }

func (v Vault) path(project, name string, src model.Source) string {
	identity := project + "\x00" + name + "\x00" + src.URL + "\x00" + src.CredentialEnv
	if src.Acquisition != nil && src.Acquisition.Auth != "" && src.Acquisition.Auth != "bearer" {
		identity += "\x00" + src.Acquisition.Auth + "\x00" + src.Acquisition.AuthHeader
	}
	id := sha256.Sum256([]byte(identity))
	return filepath.Join(v.Root, "credentials", fmt.Sprintf("%x", id))
}

func (v Vault) Save(project, name string, src model.Source, secret string) error {
	if !model.ValidID(project) || !model.ValidID(name) || src.CredentialEnv == "" || src.Validate() != nil {
		return errors.New("source does not accept credentials")
	}
	if secret == "" || len(secret) > 8192 || strings.ContainsAny(secret, "\r\n") || strings.TrimSpace(secret) != secret {
		return errors.New("expected a single bearer token on standard input")
	}
	data, err := protect([]byte(secret))
	if err != nil {
		return err
	}
	path := v.path(project, name, src)
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".provision-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(file.Name(), path)
}

func (v Vault) Read(project, name string, src model.Source) (string, error) {
	path := v.path(project, name, src)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	raw, err := unprotect(data)
	if err != nil || len(raw) == 0 {
		return "", errors.New("cannot unlock source credential")
	}
	return string(raw), nil
}
