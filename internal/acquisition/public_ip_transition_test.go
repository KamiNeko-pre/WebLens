package acquisition

import (
	"net"
	"testing"
)

func TestPublicIPPolicyBlocksCGNATAndIPv6Transition(t *testing.T) {
	blocked := []string{
		"100.64.0.1",
		"100.127.255.254",
		"169.254.169.254",
		"64:ff9b::169.254.169.254",
		"64:ff9b:1::10.0.0.1",
		"2002:7f00:0001::1",
		"2001::1",
	}
	for _, raw := range blocked {
		ip := net.ParseIP(raw)
		if ip == nil {
			t.Fatalf("failed to parse test IP %q", raw)
		}
		if isPublicIP(ip) {
			t.Fatalf("expected non-public/transition IP %s to be blocked", raw)
		}
	}
	for _, raw := range []string{"1.1.1.1", "8.8.8.8", "2606:4700:4700::1111"} {
		ip := net.ParseIP(raw)
		if ip == nil || !isPublicIP(ip) {
			t.Fatalf("expected public IP %s to be allowed", raw)
		}
	}
}
