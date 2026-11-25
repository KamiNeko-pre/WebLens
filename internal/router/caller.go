package router

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"gorelay/internal/contract"
	"gorelay/internal/fetchgov"
)

func ValidateCallerTokens() error {
	_, err := loadCallerTokens()
	return err
}

func loadCallerTokens() (map[[sha256.Size]byte]contract.Caller, error) {
	raw := strings.TrimSpace(os.Getenv("GORELAY_CALLER_TOKENS_JSON"))
	if raw == "" {
		return nil, nil
	}
	var entries map[string]contract.Caller
	if err := json.Unmarshal([]byte(raw), &entries); err != nil || len(entries) == 0 {
		return nil, errors.New("GORELAY_CALLER_TOKENS_JSON must map Bearer tokens to caller_id and allowed_profiles")
	}
	admin := strings.TrimSpace(os.Getenv("GORELAY_ADMIN_TOKEN"))
	callers := make(map[[sha256.Size]byte]contract.Caller, len(entries))
	for token, caller := range entries {
		if token == "" || strings.ContainsAny(token, " \t\r\n") || token == admin ||
			strings.TrimSpace(caller.ID) == "" || len(caller.AllowedProfiles) == 0 {
			return nil, errors.New("caller entries require a distinct Bearer token, caller_id and at least one allowed profile")
		}
		for i, profile := range caller.AllowedProfiles {
			caller.AllowedProfiles[i] = fetchgov.CanonicalAuthProfileID(profile)
		}
		callers[sha256.Sum256([]byte("Bearer "+token))] = caller
	}
	return callers, nil
}

func authMiddleware() gin.HandlerFunc {
	callers, err := loadCallerTokens()
	admin := strings.TrimSpace(os.Getenv("GORELAY_ADMIN_TOKEN"))
	production := strings.EqualFold(os.Getenv("GORELAY_ENV"), "production")
	return func(c *gin.Context) {
		if err != nil {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "caller authorization configuration is invalid"})
			return
		}
		got := c.GetHeader("Authorization")
		if admin != "" && subtle.ConstantTimeCompare([]byte(got), []byte("Bearer "+admin)) == 1 ||
			admin == "" && len(callers) == 0 && !production {
			c.Next()
			return
		}
		if caller, found := callers[sha256.Sum256([]byte(got))]; found {
			c.Request = c.Request.WithContext(contract.WithCaller(c.Request.Context(), caller))
			c.Next()
			return
		}
		// Allow short-lived signed export tickets exclusively on GET /api/v1/jobs/:id/export
		// so authorized users can click CSV download links directly in a browser.
		if got == "" && c.Request.Method == http.MethodGet && c.FullPath() == "/api/v1/jobs/:id/export" {
			if ticket := strings.TrimSpace(c.Query("ticket")); ticket != "" {
				jobID, idErr := strconv.ParseUint(strings.TrimSpace(c.Param("id")), 10, 64)
				if idErr == nil && jobID > 0 {
					format := c.DefaultQuery("format", "json")
					view := c.Query("view")
					if scopedCaller, verifyErr := contract.VerifyExportTicket(ticket, jobID, format, view); verifyErr == nil {
						if scopedCaller != nil {
							c.Request = c.Request.WithContext(contract.WithCaller(c.Request.Context(), *scopedCaller))
						}
						c.Next()
						return
					}
				}
			}
		}
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
	}
}

func requireAdmin(c *gin.Context) {
	if _, limited := contract.CallerFromContext(c.Request.Context()); limited {
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": contract.ErrForbidden.Error()})
		return
	}
	c.Next()
}
