package auth

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
	"github.com/golang-jwt/jwt/v5"
	"github.com/jmoiron/sqlx"
	"golang.org/x/crypto/bcrypt"

	"gotrade/internal/config"
	"gotrade/internal/model"
)

// Claims defines the JWT payload signed by the auth service.
type Claims struct {
	UserID   uint64 `json:"userId"`
	Username string `json:"username"`
	Role     string `json:"role"`
	jwt.RegisteredClaims
}

// Service handles user registration, authentication, and JWT operations.
type Service struct {
	db        *sqlx.DB
	jwtSecret []byte
	jwtExpire time.Duration
}

// NewService constructs a new auth Service.
func NewService(db *sqlx.DB, cfg config.Config) *Service {
	expire := cfg.JWTExpire
	if expire <= 0 {
		expire = 24 * time.Hour
	}
	return &Service{
		db:        db,
		jwtSecret: []byte(cfg.JWTSecret),
		jwtExpire: expire,
	}
}

// Register creates a new CUSTOMER user with a bcrypt-hashed password.
func (s *Service) Register(ctx context.Context, username, password string) (*model.User, error) {
	username = strings.TrimSpace(username)
	unameRunes := utf8.RuneCountInString(username)
	if unameRunes < 3 || unameRunes > 64 {
		return nil, fmt.Errorf("%w: username must be between 3 and 64 characters", model.ErrBadRequest)
	}
	if len(password) < 6 || len(password) > 72 {
		return nil, fmt.Errorf("%w: password must be between 6 and 72 characters", model.ErrBadRequest)
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}

	const insertQ = `INSERT INTO app_user (username, password_hash, role, status) VALUES (?, ?, ?, ?)`
	res, err := s.db.ExecContext(ctx, insertQ, username, string(hash), model.RoleCustomer, "ACTIVE")
	if err != nil {
		if isDuplicateKeyErr(err) {
			return nil, fmt.Errorf("%w: username already exists", model.ErrConflict)
		}
		return nil, fmt.Errorf("insert user: %w", err)
	}

	id, err := res.LastInsertId()
	if err != nil {
		return nil, fmt.Errorf("read inserted user id: %w", err)
	}

	return s.GetUserByID(ctx, uint64(id))
}

// Login validates credentials and returns a signed HS256 JWT along with the user record.
func (s *Service) Login(ctx context.Context, username, password string) (string, *model.User, error) {
	username = strings.TrimSpace(username)
	if username == "" || password == "" {
		return "", nil, fmt.Errorf("%w: username and password are required", model.ErrBadRequest)
	}

	var user model.User
	const selectQ = `SELECT id, username, password_hash, role, status, created_at, updated_at FROM app_user WHERE username = ?`
	if err := s.db.GetContext(ctx, &user, selectQ, username); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil, fmt.Errorf("%w: invalid username or password", model.ErrUnauthorized)
		}
		return "", nil, fmt.Errorf("query user by username: %w", err)
	}

	if user.Status != "ACTIVE" {
		return "", nil, fmt.Errorf("%w: user account is not active", model.ErrForbidden)
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)); err != nil {
		return "", nil, fmt.Errorf("%w: invalid username or password", model.ErrUnauthorized)
	}

	token, err := s.GenerateToken(&user)
	if err != nil {
		return "", nil, fmt.Errorf("generate token: %w", err)
	}
	return token, &user, nil
}

// GetUserByID fetches a user record by primary key.
func (s *Service) GetUserByID(ctx context.Context, userID uint64) (*model.User, error) {
	var user model.User
	const selectQ = `SELECT id, username, password_hash, role, status, created_at, updated_at FROM app_user WHERE id = ?`
	if err := s.db.GetContext(ctx, &user, selectQ, userID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: user not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("query user by id: %w", err)
	}
	return &user, nil
}

// GenerateToken mints a signed HS256 JWT for the given user.
func (s *Service) GenerateToken(user *model.User) (string, error) {
	if user == nil || user.ID == 0 {
		return "", fmt.Errorf("%w: invalid user for token generation", model.ErrBadRequest)
	}

	now := time.Now().UTC()
	claims := Claims{
		UserID:   user.ID,
		Username: user.Username,
		Role:     user.Role,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   strconv.FormatUint(user.ID, 10),
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(s.jwtExpire)),
		},
	}

	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := token.SignedString(s.jwtSecret)
	if err != nil {
		return "", fmt.Errorf("sign jwt: %w", err)
	}
	return signed, nil
}

// ParseToken validates an HS256 JWT string and returns its claims.
func (s *Service) ParseToken(tokenStr string) (*Claims, error) {
	tokenStr = strings.TrimSpace(tokenStr)
	if tokenStr == "" {
		return nil, fmt.Errorf("%w: empty token", model.ErrUnauthorized)
	}

	claims := &Claims{}
	token, err := jwt.ParseWithClaims(
		tokenStr,
		claims,
		func(t *jwt.Token) (any, error) {
			if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
				return nil, fmt.Errorf("%w: unexpected signing method", model.ErrUnauthorized)
			}
			return s.jwtSecret, nil
		},
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
	)
	if err != nil || !token.Valid || claims.UserID == 0 {
		return nil, fmt.Errorf("%w: invalid or expired token", model.ErrUnauthorized)
	}
	return claims, nil
}

func isDuplicateKeyErr(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1062
}
