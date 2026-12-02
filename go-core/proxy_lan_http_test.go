package main

import (
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLANProxyUsesHTTPWithoutCertificates(t *testing.T) {
	var ip string
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	for _, addr := range addrs {
		if address, _, err := net.ParseCIDR(addr.String()); err == nil && address.To4() != nil && address.IsPrivate() {
			ip = address.String()
			break
		}
	}
	if ip == "" {
		t.Skip("no private IPv4 address")
	}
	c := newCore(t.TempDir(), "https://server.example.test")
	defer c.shutdown()
	c.endpointIP = ip
	port := availableProxyPort(t)
	certificate := filepath.Join(c.home, ".newnoa", fmt.Sprintf("lan-proxy-%d-certificate.pem", port))
	if err := os.MkdirAll(certificate, 0700); err != nil {
		t.Fatal(err)
	}
	if err := c.startProxyOn("", port, true); err != nil {
		t.Fatal(err)
	}
	want := "http://" + net.JoinHostPort(ip, fmt.Sprint(port)) + "/v1"
	if got := c.proxyEndpoints(); len(got) != 1 || got[0] != want {
		t.Fatalf("LAN endpoints: %v, want %s", got, want)
	}
	client := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for _, base := range []string{want, c.proxyBaseURL() + "/v1"} {
		resp, err := client.Get(base + "/models")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized || resp.TLS != nil {
			t.Fatalf("%s: status %d, TLS %t", base, resp.StatusCode, resp.TLS != nil)
		}
	}
	result, err := c.configureProxyEndpoint(ip, true)
	if err != nil || result["reachable"] != true {
		t.Fatalf("test advertised address: %v, %v", result, err)
	}
}
