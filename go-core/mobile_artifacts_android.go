package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
)

// Set by the Android runtime build after compiling the pinned FRP source.
var androidFRPCSHA256 string

func init() {
	verifiedFRPC = verifiedAndroidFRPC
	configureFRPCProcess = func(command *exec.Cmd) { command.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL} }
}

func verifiedAndroidFRPC() (string, error) {
	executable, err := os.Executable()
	if err != nil {
		return "", err
	}
	binary := filepath.Join(filepath.Dir(executable), "libnewnoa_frpc.so")
	file, err := os.Open(binary)
	if err != nil {
		return "", errors.New("Android FRP runtime is missing")
	}
	defer file.Close()
	digest := sha256.New()
	if _, err = io.Copy(digest, file); err != nil || hex.EncodeToString(digest.Sum(nil)) != androidFRPCSHA256 {
		return "", errors.New("Android FRP runtime integrity check failed")
	}
	return binary, nil
}
