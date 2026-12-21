package credential

import (
	"errors"
	"syscall"
	"unsafe"
)

var crypt = syscall.NewLazyDLL("crypt32.dll")

type dataBlob struct {
	Size uint32
	Data *byte
}

func protect(data []byte) ([]byte, error)   { return transform(data, "CryptProtectData") }
func unprotect(data []byte) ([]byte, error) { return transform(data, "CryptUnprotectData") }

// DPAPI protects the token for the current Windows user. No UI, machine-wide
// scope, or external key files are used.
func transform(data []byte, operation string) ([]byte, error) {
	if len(data) == 0 || len(data) > 65536 {
		return nil, errors.New("invalid credential length")
	}
	in := dataBlob{Size: uint32(len(data)), Data: &data[0]}
	var out dataBlob
	ok, _, err := crypt.NewProc(operation).Call(uintptr(unsafe.Pointer(&in)), 0, 0, 0, 0, 1, uintptr(unsafe.Pointer(&out)))
	if ok == 0 {
		return nil, err
	}
	defer syscall.LocalFree(syscall.Handle(unsafe.Pointer(out.Data)))
	return append([]byte(nil), unsafe.Slice(out.Data, int(out.Size))...), nil
}
