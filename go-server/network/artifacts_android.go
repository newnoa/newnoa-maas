package network

import (
	"errors"
	"os/exec"
	"syscall"
)

// Set by the APK build after linking the pinned EasyTier source with the NDK.
var androidEasyTierCoreSHA256 string
var androidEasyTierCLISHA256 string

func init() {
	platformOverlayArtifact = func(dir, name string) (string, bool, error) {
		var filename, expected string
		switch name {
		case "easytier-core":
			filename, expected = "libnewnoa_easytier_core.so", androidEasyTierCoreSHA256
		case "easytier-cli":
			filename, expected = "libnewnoa_easytier_cli.so", androidEasyTierCLISHA256
		default:
			return "", true, errors.New("unknown Android EasyTier executable")
		}
		path, err := verifiedEmbeddedArtifact(dir, filename, expected)
		return path, true, err
	}
	configureOverlayProcess = func(cmd *exec.Cmd) {
		cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	}
}
