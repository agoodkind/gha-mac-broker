package server

import (
	"bytes"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"

	"goodkind.io/gha-mac-broker/internal/cas"
)

var errInvalidClientConfig = errors.New(
	"each cache client needs a name and a distinct nonempty token",
)

func readCacheTokens(paths map[string]string, admin []byte) (map[string][]byte, error) {
	tokens := make(map[string][]byte, len(paths))
	for client, path := range paths {
		// #nosec G304 -- The operator configures the credential file on the broker.
		data, err := os.ReadFile(path)
		if err != nil {
			slog.Error("cas credential read failed", "client", client, "err", err)

			return nil, fmt.Errorf("read cache credential for %s: %w", client, err)
		}

		value := bytes.TrimSpace(data)
		if client == "" || len(value) == 0 || bytes.Equal(value, admin) {
			return nil, errInvalidClientConfig
		}

		for _, existing := range tokens {
			if bytes.Equal(existing, value) {
				return nil, errInvalidClientConfig
			}
		}

		tokens[client] = value
	}

	return tokens, nil
}

func (s *Server) cacheAccess() http.Handler {
	if len(s.casTokens) == 0 {
		return s.RequireBearer(
			http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				request.Header.Set(cas.ClientHeader, "shared")
				s.casHandler.ServeHTTP(writer, request)
			}),
		)
	}

	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		scheme, token, _ := strings.Cut(request.Header.Get("Authorization"), " ")
		if strings.EqualFold(scheme, "Bearer") {
			for name, value := range s.casTokens {
				if subtle.ConstantTimeCompare(value, []byte(token)) == 1 {
					request.Header.Set(cas.ClientHeader, name)
					s.casHandler.ServeHTTP(writer, request)

					return
				}
			}
		}

		http.Error(writer, "unauthorized", http.StatusUnauthorized)
	})
}
