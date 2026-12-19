package main

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"golang.org/x/crypto/argon2"
)

const (
	localAdminUsername = "admin"
	localSessionTTL    = time.Hour
	maxLocalUsers      = 256
	localAttemptLimit  = 8
)

var localUsername = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{2,63}$`)

type localUser struct {
	Username string `json:"username"`
	Role     string `json:"role"`
	Disabled bool   `json:"disabled"`
}

type localPassword struct {
	Salt string `json:"salt"`
	Hash string `json:"hash"`
}

type localAccount struct {
	localUser
	Password localPassword `json:"password"`
}

func (a localAccount) principal() principal {
	return principal{Role: a.Role, Method: "local", Subject: a.Username, Name: a.Username}
}

type localLoginAttempts struct {
	until time.Time
	count int
}

type localConsoleAuth struct {
	origin   string
	hashJobs chan struct{}
	mu       sync.Mutex
	attempts map[string]localLoginAttempts
}

func (a *localConsoleAuth) allowLogin(key string, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	for username, window := range a.attempts {
		if !now.Before(window.until) {
			delete(a.attempts, username)
		}
	}
	window := a.attempts[key]
	if window.count >= localAttemptLimit {
		return false
	}
	if window.count == 0 {
		window.until = now.Add(time.Minute)
	}
	window.count++
	a.attempts[key] = window
	return true
}

func localPasswordHash(password string, salt []byte) []byte {
	return argon2.IDKey([]byte(password), salt, 2, 19*1024, 1, 32)
}

func newLocalPassword(password string) (localPassword, error) {
	if len(password) > 256 || utf8.RuneCountInString(password) < 15 {
		return localPassword{}, problem(http.StatusBadRequest, "a senha deve ter ao menos 15 caracteres e no máximo 256 bytes")
	}
	salt := make([]byte, 16)
	rand.Read(salt)
	return localPassword{
		Salt: base64.RawStdEncoding.EncodeToString(salt),
		Hash: base64.RawStdEncoding.EncodeToString(localPasswordHash(password, salt)),
	}, nil
}

func (p localPassword) matches(password string) bool {
	salt, _ := base64.RawStdEncoding.DecodeString(p.Salt)
	want, _ := base64.RawStdEncoding.DecodeString(p.Hash)
	if len(salt) != 16 || len(want) != 32 {
		// Keep the cost of an unknown account comparable to a known account.
		localPasswordHash(password, make([]byte, 16))
		return false
	}
	return subtle.ConstantTimeCompare(want, localPasswordHash(password, salt)) == 1
}

func (s *Store) enableLocalAuth(origin, initialPassword string) error {
	public, err := trustedIdentityURL(origin, true)
	if err != nil {
		return fmt.Errorf("login local: configure BATUTA_PUBLIC_URL com HTTPS ou HTTP em loopback: %w", err)
	}
	var initialized bool
	if _, err = s.readActive(func(state *State) any {
		_, initialized = state.LocalUsers[localAdminUsername]
		return nil
	}); err != nil {
		return err
	}
	if !initialized {
		password, err := newLocalPassword(initialPassword)
		if err != nil {
			return fmt.Errorf("configure BATUTA_LOCAL_ADMIN_PASSWORD no primeiro início: %w", err)
		}
		if err = s.updateActive(func(state *State) error {
			if state.LocalUsers == nil {
				state.LocalUsers = map[string]localAccount{}
			}
			if _, exists := state.LocalUsers[localAdminUsername]; !exists {
				state.LocalUsers[localAdminUsername] = localAccount{
					localUser: localUser{Username: localAdminUsername, Role: "admin"}, Password: password,
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	s.localAuth = &localConsoleAuth{
		origin: public.String(), hashJobs: make(chan struct{}, 2), attempts: map[string]localLoginAttempts{},
	}
	return nil
}

var invalidLocalLogin = apiError{http.StatusUnauthorized, "usuário ou senha inválidos"}

func (a *api) localLogin(w http.ResponseWriter, r *http.Request) {
	auth := a.store.localAuth
	if auth == nil {
		respond(w, http.StatusNotFound, Object{"error": "login local indisponível"})
		return
	}
	authHeaders(w)
	if r.Header.Get("Origin") != auth.origin {
		respond(w, http.StatusForbidden, Object{"error": "origem da sessão inválida"})
		return
	}
	var input struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := decodeBounded(w, r, &input, 4096); err != nil || len(input.Password) > 256 {
		respond(w, http.StatusBadRequest, Object{"error": "credenciais inválidas"})
		return
	}
	username := strings.ToLower(strings.TrimSpace(input.Username))
	var account localAccount
	if _, err := a.store.readActive(func(s *State) any {
		account = s.LocalUsers[username]
		return nil
	}); err != nil {
		respond(w, http.StatusServiceUnavailable, Object{"error": "sessão indisponível"})
		return
	}
	if !auth.allowLogin(account.Username, time.Now()) {
		w.Header().Set("Retry-After", "60")
		respond(w, http.StatusTooManyRequests, Object{"error": "muitas tentativas. Tente novamente em um minuto"})
		return
	}
	select {
	case auth.hashJobs <- struct{}{}:
	default:
		w.Header().Set("Retry-After", "1")
		respond(w, http.StatusTooManyRequests, Object{"error": "login ocupado. Tente novamente"})
		return
	}
	valid := account.Password.matches(input.Password)
	<-auth.hashJobs
	if !valid || account.Disabled {
		respond(w, invalidLocalLogin.status, Object{"error": invalidLocalLogin.message})
		return
	}
	err := a.startConsoleSession(w, r, account.principal(), localSessionTTL, func(s *State) error {
		if s.LocalUsers[username] != account {
			return invalidLocalLogin
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, invalidLocalLogin) {
			respond(w, invalidLocalLogin.status, Object{"error": invalidLocalLogin.message})
		} else {
			respond(w, http.StatusServiceUnavailable, Object{"error": "sessão indisponível"})
		}
		return
	}
	respond(w, http.StatusOK, account.principal())
}

func (a *api) listLocalUsers(w http.ResponseWriter, _ *http.Request) error {
	if a.store.localAuth == nil {
		return problem(http.StatusNotFound, "login local indisponível")
	}
	raw, err := a.store.readActive(func(s *State) any {
		users := make([]localUser, 0, len(s.LocalUsers))
		for _, account := range s.LocalUsers {
			users = append(users, account.localUser)
		}
		sort.Slice(users, func(i, j int) bool { return users[i].Username < users[j].Username })
		return users
	})
	if err == nil {
		respond(w, http.StatusOK, raw)
	}
	return err
}

func validLocalRole(role string) bool {
	return role == "admin" || role == "developer" || role == "viewer"
}

func (a *api) createLocalUser(w http.ResponseWriter, r *http.Request) error {
	if a.store.localAuth == nil {
		return problem(http.StatusNotFound, "login local indisponível")
	}
	var input struct {
		Username string `json:"username"`
		Password string `json:"password"`
		Role     string `json:"role"`
	}
	if err := decodeBounded(w, r, &input, 4096); err != nil {
		return err
	}
	username := strings.ToLower(strings.TrimSpace(input.Username))
	if !localUsername.MatchString(username) {
		return problem(http.StatusBadRequest, "use de 3 a 64 caracteres: letras, números, ponto, hífen ou sublinhado")
	}
	if input.Role == "" {
		input.Role = "viewer"
	}
	if !validLocalRole(input.Role) {
		return problem(http.StatusBadRequest, "papel local inválido: use admin, developer ou viewer")
	}
	password, err := newLocalPassword(input.Password)
	if err != nil {
		return err
	}
	user := localUser{Username: username, Role: input.Role}
	if err := a.store.updateActive(func(s *State) error {
		if _, exists := s.LocalUsers[username]; exists {
			return problem(http.StatusConflict, "usuário já cadastrado")
		}
		if len(s.LocalUsers) >= maxLocalUsers {
			return problem(http.StatusConflict, "limite de usuários locais atingido")
		}
		s.LocalUsers[username] = localAccount{localUser: user, Password: password}
		s.audit(authenticatedPrincipal(r), "user.create", "user", username, "")
		return nil
	}); err != nil {
		return err
	}
	respond(w, http.StatusCreated, user)
	return nil
}

func (a *api) updateLocalUser(w http.ResponseWriter, r *http.Request) error {
	if a.store.localAuth == nil {
		return problem(http.StatusNotFound, "login local indisponível")
	}
	username := r.PathValue("username")
	var input struct {
		Password *string `json:"password"`
		Disabled *bool   `json:"disabled"`
		Role     *string `json:"role"`
	}
	if err := decodeBounded(w, r, &input, 4096); err != nil {
		return err
	}
	if input.Password == nil && input.Disabled == nil && input.Role == nil {
		return problem(http.StatusBadRequest, "informe a nova senha, o estado ou o papel da conta")
	}
	if input.Role != nil && !validLocalRole(*input.Role) {
		return problem(http.StatusBadRequest, "papel local inválido: use admin, developer ou viewer")
	}
	if username == localAdminUsername && ((input.Disabled != nil && *input.Disabled) || (input.Role != nil && *input.Role != "admin")) {
		return problem(http.StatusConflict, "a conta inicial admin precisa permanecer ativa e administradora")
	}
	var password localPassword
	if input.Password != nil {
		var err error
		password, err = newLocalPassword(*input.Password)
		if err != nil {
			return err
		}
	}
	var user localUser
	if err := a.store.updateActive(func(s *State) error {
		account, exists := s.LocalUsers[username]
		if !exists {
			return problem(http.StatusNotFound, "usuário não encontrado")
		}
		if input.Password != nil {
			account.Password = password
		}
		if input.Disabled != nil {
			account.Disabled = *input.Disabled
		}
		if input.Role != nil {
			account.Role = *input.Role
		}
		for key, current := range s.ConsoleSessions {
			if current.User.Method == "local" && current.User.Subject == username {
				delete(s.ConsoleSessions, key)
			}
		}
		s.LocalUsers[username] = account
		user = account.localUser
		s.audit(authenticatedPrincipal(r), "user.update", "user", username, "")
		return nil
	}); err != nil {
		return err
	}
	respond(w, http.StatusOK, user)
	return nil
}
