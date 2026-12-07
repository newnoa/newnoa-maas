//go:build newnoa_embedded_frp && cgo

package main

/*
#include <stdlib.h>
*/
import "C"

import (
	"encoding/json"
	"errors"
	"net/url"
	"path/filepath"
	"sync"
	"unsafe"
)

var phoneSupply struct {
	sync.Mutex
	core *core
}

func phoneSupplyAPIHost(host string) bool {
	switch host {
	case "dev-api.newnoa.com", "dev-api.newnoa.ai", "api.newnoa.com", "api.newnoa.ai":
		return true
	default:
		return false
	}
}

//export newnoa_supply_open
func newnoa_supply_open(home, origin *C.char) *C.char {
	return phoneSupplyResult(func() (any, error) {
		if phoneSupply.core != nil {
			return nil, errors.New("supply runtime is active")
		}
		path := C.GoString(home)
		control, err := url.Parse(C.GoString(origin))
		if !filepath.IsAbs(path) || err != nil || control.Scheme != "https" ||
			control.User != nil || control.Path != "" || control.RawQuery != "" || control.ForceQuery ||
			control.Fragment != "" || !phoneSupplyAPIHost(control.Host) {
			return nil, errors.New("invalid supply configuration")
		}
		phoneSupply.core = &core{home: path, control: control.String(), localKey: randomToken()}
		return nil, nil
	})
}

//export newnoa_supply_call
func newnoa_supply_call(method, payload *C.char) *C.char {
	return phoneSupplyResult(func() (any, error) {
		if phoneSupply.core == nil {
			return nil, errors.New("supply runtime is unavailable")
		}
		name := C.GoString(method)
		switch name {
		case "connector.ensure", "connector.status", "model.assess":
			return phoneSupply.core.handle(name, json.RawMessage(C.GoString(payload)))
		default:
			return nil, errors.New("unsupported supply operation")
		}
	})
}

//export newnoa_remote_peer_wake
func newnoa_remote_peer_wake(origin, payload *C.char) *C.char {
	control, err := url.Parse(C.GoString(origin))
	if err != nil || control.Scheme != "https" || control.User != nil || control.Path != "" ||
		control.RawQuery != "" || control.ForceQuery || control.Fragment != "" || !phoneSupplyAPIHost(control.Host) {
		return C.CString(`{"ok":false}`)
	}
	client := &core{control: control.String()}
	if _, err := client.remoteRPC("remote.peer.wake", json.RawMessage(C.GoString(payload))); err != nil {
		return C.CString(`{"ok":false}`)
	}
	return C.CString(`{"ok":true}`)
}

//export newnoa_supply_close
func newnoa_supply_close() *C.char {
	return phoneSupplyResult(func() (any, error) {
		if phoneSupply.core != nil {
			if connector := phoneSupply.core.connector; connector != nil {
				connector.stop()
				<-connector.done
			}
			phoneSupply.core.shutdown()
			phoneSupply.core = nil
		}
		return nil, nil
	})
}

//export newnoa_supply_free
func newnoa_supply_free(value *C.char) {
	C.free(unsafe.Pointer(value))
}

func phoneSupplyResult(action func() (any, error)) *C.char {
	phoneSupply.Lock()
	defer phoneSupply.Unlock()
	result, err := action()
	if err != nil {
		return C.CString(`{"ok":false}`)
	}
	raw, err := json.Marshal(map[string]any{"ok": true, "value": result})
	if err != nil {
		return C.CString(`{"ok":false}`)
	}
	return C.CString(string(raw))
}
