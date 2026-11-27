package auth

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/jmoiron/sqlx"

	"gotrade/internal/config"
	"gotrade/internal/httpx"
	"gotrade/internal/model"
)

func init() {
	gin.SetMode(gin.TestMode)
}

type fakeUserRow struct {
	role   string
	status string
}

type fakeUserStore struct {
	mu          sync.Mutex
	users       map[uint64]fakeUserRow
	queryErr    error
	queryCount  int
	lastQuery   string
	lastArgUser uint64
}

var (
	fakeDriverOnce sync.Once
	fakeStoresMu   sync.Mutex
	fakeStores     = map[string]*fakeUserStore{}
	fakeStoreSeq   atomic.Uint64
)

type fakeDriver struct{}

func (fakeDriver) Open(name string) (driver.Conn, error) {
	fakeStoresMu.Lock()
	store := fakeStores[name]
	fakeStoresMu.Unlock()
	if store == nil {
		return nil, fmt.Errorf("unknown fake store %q", name)
	}
	return &fakeConn{store: store}, nil
}

type fakeConn struct {
	store *fakeUserStore
}

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not implemented") }
func (c *fakeConn) Close() error                        { return nil }
func (c *fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("not implemented") }

func (c *fakeConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.store.mu.Lock()
	defer c.store.mu.Unlock()

	c.store.queryCount++
	c.store.lastQuery = query

	if c.store.queryErr != nil {
		return nil, c.store.queryErr
	}

	var uid uint64
	if len(args) > 0 {
		switch v := args[0].Value.(type) {
		case int64:
			uid = uint64(v)
		case uint64:
			uid = v
		}
	}
	c.store.lastArgUser = uid

	row, ok := c.store.users[uid]
	if !ok {
		return &fakeRows{cols: []string{"role", "status"}}, nil
	}
	return &fakeRows{
		cols: []string{"role", "status"},
		data: [][]driver.Value{{row.role, row.status}},
	}, nil
}

type fakeRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func newTestAuthService(t *testing.T, store *fakeUserStore) *Service {
	t.Helper()
	fakeDriverOnce.Do(func() {
		sql.Register("auth_middleware_fake_mysql", fakeDriver{})
	})

	dsn := fmt.Sprintf("store-%d", fakeStoreSeq.Add(1))
	fakeStoresMu.Lock()
	fakeStores[dsn] = store
	fakeStoresMu.Unlock()

	sqlDB, err := sql.Open("auth_middleware_fake_mysql", dsn)
	if err != nil {
		t.Fatalf("open fake db: %v", err)
	}
	t.Cleanup(func() {
		_ = sqlDB.Close()
		fakeStoresMu.Lock()
		delete(fakeStores, dsn)
		fakeStoresMu.Unlock()
	})

	db := sqlx.NewDb(sqlDB, "mysql")
	return NewService(db, config.Config{
		JWTSecret: "test-secret-key-for-auth-middleware",
		JWTExpire: time.Hour,
	})
}

func TestAuthMiddlewareRejectsZeroUserIDAndAcceptsValidToken(t *testing.T) {
	svc := newTestAuthService(t, &fakeUserStore{})

	r := gin.New()
	r.GET("/protected", svc.AuthMiddleware(), func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"userId":   GetUserID(c),
			"role":     GetUserRole(c),
			"username": GetUsername(c),
		})
	})

	t.Run("rejects signed JWT with zero userId", func(t *testing.T) {
		now := time.Now().UTC()
		zeroClaims := Claims{
			UserID:   0,
			Username: "ghost",
			Role:     model.RoleMerchant,
			RegisteredClaims: jwt.RegisteredClaims{
				IssuedAt:  jwt.NewNumericDate(now),
				ExpiresAt: jwt.NewNumericDate(now.Add(time.Hour)),
			},
		}
		tok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, zeroClaims).SignedString(svc.jwtSecret)
		if err != nil {
			t.Fatalf("sign token: %v", err)
		}

		req := httptest.NewRequest(http.MethodGet, "/protected", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)

		if w.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want %d", w.Code, http.StatusUnauthorized)
		}
	})

	t.Run("accepts valid JWT with positive userId", func(t *testing.T) {
		tok, err := svc.GenerateToken(&model.User{
			ID:       7,
			Username: "alice",
			Role:     model.RoleCustomer,
		})
		if err != nil {
			t.Fatalf("generate token: %v", err)
		}

		req := httptest.NewRequest(http.MethodGet, "/protected", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d", w.Code, http.StatusOK)
		}
	})
}

func TestRequireMerchantAlwaysVerifiesRoleAndStatusInDB(t *testing.T) {
	cases := []struct {
		name           string
		jwtRole        string
		userID         uint64
		dbRow          *fakeUserRow
		dbErr          error
		wantStatus     int
		wantCode       string
		wantNextCalled bool
		wantQueryCount int
	}{
		{
			name:           "active merchant in JWT and DB succeeds after DB check",
			jwtRole:        model.RoleMerchant,
			userID:         10,
			dbRow:          &fakeUserRow{role: model.RoleMerchant, status: "ACTIVE"},
			wantStatus:     http.StatusOK,
			wantNextCalled: true,
			wantQueryCount: 1,
		},
		{
			name:           "demoted merchant with stale MERCHANT JWT is rejected with 403",
			jwtRole:        model.RoleMerchant,
			userID:         11,
			dbRow:          &fakeUserRow{role: model.RoleCustomer, status: "ACTIVE"},
			wantStatus:     http.StatusForbidden,
			wantCode:       "FORBIDDEN",
			wantNextCalled: false,
			wantQueryCount: 1,
		},
		{
			name:           "disabled merchant with stale MERCHANT JWT is rejected with 403",
			jwtRole:        model.RoleMerchant,
			userID:         12,
			dbRow:          &fakeUserRow{role: model.RoleMerchant, status: "DISABLED"},
			wantStatus:     http.StatusForbidden,
			wantCode:       "FORBIDDEN",
			wantNextCalled: false,
			wantQueryCount: 1,
		},
		{
			name:           "deleted user returns 401 UNAUTHORIZED",
			jwtRole:        model.RoleMerchant,
			userID:         13,
			dbRow:          nil,
			wantStatus:     http.StatusUnauthorized,
			wantCode:       "UNAUTHORIZED",
			wantNextCalled: false,
			wantQueryCount: 1,
		},
		{
			name:           "recently upgraded customer succeeds and updates context role",
			jwtRole:        model.RoleCustomer,
			userID:         14,
			dbRow:          &fakeUserRow{role: model.RoleMerchant, status: "ACTIVE"},
			wantStatus:     http.StatusOK,
			wantNextCalled: true,
			wantQueryCount: 1,
		},
		{
			name:           "database error returns 500 without leaking raw db message",
			jwtRole:        model.RoleMerchant,
			userID:         15,
			dbErr:          errors.New("mysql connection refused 10.1.2.3:3306"),
			wantStatus:     http.StatusInternalServerError,
			wantCode:       "INTERNAL_ERROR",
			wantNextCalled: false,
			wantQueryCount: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeUserStore{
				users:    map[uint64]fakeUserRow{},
				queryErr: tc.dbErr,
			}
			if tc.dbRow != nil {
				store.users[tc.userID] = *tc.dbRow
			}
			svc := newTestAuthService(t, store)

			tok, err := svc.GenerateToken(&model.User{
				ID:       tc.userID,
				Username: "merchant_user",
				Role:     tc.jwtRole,
			})
			if err != nil {
				t.Fatalf("generate token: %v", err)
			}

			nextCalled := false
			var seenRole string
			r := gin.New()
			r.GET("/merchant/skus", svc.AuthMiddleware(), svc.RequireMerchant(), func(c *gin.Context) {
				nextCalled = true
				seenRole = GetUserRole(c)
				c.Status(http.StatusOK)
			})

			req := httptest.NewRequest(http.MethodGet, "/merchant/skus", nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)

			if w.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", w.Code, tc.wantStatus, w.Body.String())
			}
			if nextCalled != tc.wantNextCalled {
				t.Fatalf("nextCalled = %v, want %v", nextCalled, tc.wantNextCalled)
			}
			if store.queryCount != tc.wantQueryCount {
				t.Fatalf("db query count = %d, want %d", store.queryCount, tc.wantQueryCount)
			}
			if !strings.Contains(store.lastQuery, "SELECT role, status FROM app_user WHERE id = ?") {
				t.Fatalf("unexpected query: %q", store.lastQuery)
			}
			if tc.wantNextCalled && seenRole != model.RoleMerchant {
				t.Fatalf("context role = %q, want %q", seenRole, model.RoleMerchant)
			}
			if tc.wantCode != "" {
				var env httpx.Envelope
				if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
					t.Fatalf("unmarshal error response: %v", err)
				}
				if env.Code != tc.wantCode {
					t.Fatalf("code = %q, want %q", env.Code, tc.wantCode)
				}
				if strings.Contains(w.Body.String(), "10.1.2.3") {
					t.Fatalf("raw DB error leaked to client: %s", w.Body.String())
				}
			}
		})
	}
}
