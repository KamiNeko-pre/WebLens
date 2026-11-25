package fetchgov

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestHTTPOnlyBlockDoesNotLockOutImmediateBrowserEscalation(t *testing.T) {
	gov := NewDomainGovernor(10, 10, 1, 60*time.Second)
	host := "strict.example.org"

	// 1. Plain HTTP 403 trips the HTTP-only circuit, NOT the browser circuit.
	gov.RecordBlock(host, &GovernanceError{Code: ErrCodeAuthRequired, Host: host, StatusCode: 403})
	if err := gov.AllowAndWait(context.Background(), host, 0); err == nil {
		t.Fatal("expected plain HTTP AllowAndWait to be blocked after HTTP 403 circuit trip")
	}
	if err := gov.AllowAndWaitBrowser(context.Background(), host); err != nil {
		t.Fatalf("expected immediate browser escalation to bypass HTTP-only 403 circuit, got %v", err)
	}

	// 2. Upstream 429 rate-limit trips the GLOBAL circuit, blocking both HTTP and browser.
	rateHost := "limited.example.org"
	gov.RecordBlock(rateHost, &GovernanceError{Code: ErrCodeRateLimited, Host: rateHost, StatusCode: 429, RetryAfterSec: 30})
	var ge *GovernanceError
	if err := gov.AllowAndWaitBrowser(context.Background(), rateHost); !errors.As(err, &ge) || ge.Code != ErrCodeCircuitOpen {
		t.Fatalf("expected 429 rate-limit circuit to block browser too, got %v", err)
	}

	// 3. Browser-level challenge block trips the GLOBAL circuit.
	gov.RecordBrowserBlock(host, &GovernanceError{Code: ErrCodeChallengeBlocked, Host: host})
	if err := gov.AllowAndWaitBrowser(context.Background(), host); !errors.As(err, &ge) || ge.Code != ErrCodeCircuitOpen {
		t.Fatalf("expected browser-side challenge block to trip global circuit, got %v", err)
	}
}

func TestValidateContentTypeWithBodyAllowsMislabeledXMLFeedButRejectsPDF(t *testing.T) {
	if err := ValidateContentTypeWithBody("application/octet-stream", `<?xml version="1.0"?><rss version="2.0"><channel></channel></rss>`); err != nil {
		t.Fatalf("expected mislabeled UTF-8 RSS feed to pass, got %v", err)
	}
	if err := ValidateContentTypeWithBody("application/octet-stream", "\x89PNG\r\n\x1a\n\x00\x00"); err == nil {
		t.Fatal("expected binary octet-stream payload to be rejected")
	}
	err := ValidateContentTypeWithBody("application/pdf", "%PDF-1.7\n")
	if err == nil || !errors.As(err, new(*GovernanceError)) {
		t.Fatalf("expected PDF to be rejected with GovernanceError, got %v", err)
	}
}
