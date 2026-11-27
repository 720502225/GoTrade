package auth

import (
	"database/sql"
	"errors"
	"log"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"gotrade/internal/httpx"
	"gotrade/internal/model"
)

const (
	ctxKeyUserID   = "userID"
	ctxKeyUserRole = "userRole"
	ctxKeyUsername = "username"
)

// AuthMiddleware extracts and validates the Authorization Bearer JWT token,
// storing userID and userRole in the gin context.
func (s *Service) AuthMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		rawHeader := strings.TrimSpace(c.GetHeader("Authorization"))
		parts := strings.SplitN(rawHeader, " ", 2)
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
			httpx.AbortError(c, http.StatusUnauthorized, "UNAUTHORIZED", "missing or malformed authorization header")
			return
		}

		tokenStr := strings.TrimSpace(parts[1])
		claims, err := s.ParseToken(tokenStr)
		if err != nil || claims == nil || claims.UserID == 0 {
			httpx.AbortError(c, http.StatusUnauthorized, "UNAUTHORIZED", "invalid or expired token")
			return
		}

		c.Set(ctxKeyUserID, claims.UserID)
		c.Set(ctxKeyUserRole, claims.Role)
		c.Set(ctxKeyUsername, claims.Username)
		c.Next()
	}
}

// RequireMerchant ensures the authenticated user is ACTIVE and has the MERCHANT role
// by querying app_user on every request so demoted or disabled users lose access immediately.
func (s *Service) RequireMerchant() gin.HandlerFunc {
	return func(c *gin.Context) {
		userID := GetUserID(c)
		if userID == 0 {
			httpx.AbortError(c, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
			return
		}
		if s.db == nil {
			log.Printf("ERROR: auth db is nil while verifying merchant role user_id=%d", userID)
			httpx.AbortError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to verify user role")
			return
		}

		var dbUser struct {
			Role   string `db:"role"`
			Status string `db:"status"`
		}
		const roleQ = `SELECT role, status FROM app_user WHERE id = ?`
		if err := s.db.GetContext(c.Request.Context(), &dbUser, roleQ, userID); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				httpx.AbortError(c, http.StatusUnauthorized, "UNAUTHORIZED", "user account not found")
				return
			}
			log.Printf("ERROR: failed to verify user role user_id=%d err=%v", userID, err)
			httpx.AbortError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to verify user role")
			return
		}

		c.Set(ctxKeyUserRole, dbUser.Role)

		if dbUser.Status != "ACTIVE" {
			httpx.AbortError(c, http.StatusForbidden, "FORBIDDEN", "user account is not active")
			return
		}
		if dbUser.Role != model.RoleMerchant {
			httpx.AbortError(c, http.StatusForbidden, "FORBIDDEN", "merchant role required")
			return
		}

		c.Next()
	}
}

// GetUserID returns the authenticated user ID stored in gin context, or 0 if absent.
func GetUserID(c *gin.Context) uint64 {
	if c == nil {
		return 0
	}
	v, ok := c.Get(ctxKeyUserID)
	if !ok {
		return 0
	}
	id, ok := v.(uint64)
	if !ok {
		return 0
	}
	return id
}

// GetUserRole returns the authenticated user role stored in gin context, or "" if absent.
func GetUserRole(c *gin.Context) string {
	if c == nil {
		return ""
	}
	v, ok := c.Get(ctxKeyUserRole)
	if !ok {
		return ""
	}
	role, ok := v.(string)
	if !ok {
		return ""
	}
	return role
}

// GetUsername returns the authenticated username stored in gin context, or "" if absent.
func GetUsername(c *gin.Context) string {
	if c == nil {
		return ""
	}
	v, ok := c.Get(ctxKeyUsername)
	if !ok {
		return ""
	}
	username, ok := v.(string)
	if !ok {
		return ""
	}
	return username
}
