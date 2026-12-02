//go:build newnoa_embedded_frp

package main

import (
	"context"
	"errors"

	"github.com/fatedier/frp/client"
	"github.com/fatedier/frp/client/proxy"
	"github.com/fatedier/frp/pkg/config"
	"github.com/fatedier/frp/pkg/config/source"
	"github.com/fatedier/frp/pkg/config/v1/validation"
	"github.com/fatedier/frp/pkg/policy/security"
)

func init() {
	embeddedFRP = startEmbeddedFRP
}

func startEmbeddedFRP(ctx context.Context, path string) (connectorFRPProcess, error) {
	common, proxies, visitors, legacy, err := config.LoadClientConfig(path, true)
	if err != nil || legacy {
		return connectorFRPProcess{}, errors.New("invalid embedded FRP configuration")
	}
	features := security.NewUnsafeFeatures(nil)
	if _, err = validation.ValidateAllClientConfig(common, proxies, visitors, features); err != nil {
		return connectorFRPProcess{}, errors.New("invalid embedded FRP settings")
	}
	settings := source.NewConfigSource()
	if err = settings.ReplaceAll(proxies, visitors); err != nil {
		return connectorFRPProcess{}, err
	}
	service, err := client.NewService(client.ServiceOptions{
		Common:                 common,
		ConfigSourceAggregator: source.NewAggregator(settings),
		UnsafeFeatures:         features,
	})
	if err != nil {
		return connectorFRPProcess{}, errors.New("embedded FRP could not start")
	}
	done := make(chan struct{})
	var exitErr error
	go func() {
		// The connector drains its active requests before closing the tunnel.
		if service.Run(context.WithoutCancel(ctx)) != nil {
			exitErr = errors.New("embedded FRP connection ended")
		}
		close(done)
	}()
	status := service.StatusExporter()
	return connectorFRPProcess{
		done: done,
		err:  func() error { return exitErr },
		ready: func(_ context.Context, names ...string) bool {
			for _, name := range names {
				value, exists := status.GetProxyStatus(name)
				if !exists || value.Phase != proxy.ProxyPhaseRunning {
					return false
				}
			}
			return true
		},
		stop: func() {
			service.Close()
			<-done
		},
	}, nil
}
