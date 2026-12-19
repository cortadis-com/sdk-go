package cortadis

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// APIError is every error the Cortadis API returns: a non-2xx REST response, a refused
// socket upgrade, or a socket `error` frame. Branch on Code; Message is for people and
// may change.
type APIError struct {
	// Status is the HTTP status, or 0 for a socket error frame.
	Status int
	// Code is the stable error code.
	Code ErrorCode
	// Message describes the error for people.
	Message string
	// RetryAfter is the server's Retry-After, when it sent one.
	RetryAfter time.Duration
	// Op is the socket op that failed (`send`, `subscribe`, ...), for socket errors.
	Op string
}

func (e *APIError) Error() string {
	where := ""
	if e.Status != 0 {
		where = fmt.Sprintf(" (HTTP %d)", e.Status)
	} else if e.Op != "" {
		where = fmt.Sprintf(" (socket %s)", e.Op)
	}
	if e.Message == "" {
		return fmt.Sprintf("cortadis: %s%s", e.Code, where)
	}
	return fmt.Sprintf("cortadis: %s%s: %s", e.Code, where, e.Message)
}

// IsCode reports whether err is an *APIError with the given code.
func IsCode(err error, code ErrorCode) bool {
	var e *APIError
	return errors.As(err, &e) && e.Code == code
}

// ErrSocketRevoked means the server closed the socket with 4401: the token was revoked
// or expired, or the agent was stopped. Reconnecting with the same token will not help.
var ErrSocketRevoked = errors.New("cortadis: socket closed 4401: token revoked or expired, or agent stopped")

// errorFromBody builds an *APIError from a non-2xx response body.
func errorFromBody(status int, body []byte, retryAfter time.Duration) *APIError {
	e := &APIError{Status: status, RetryAfter: retryAfter}
	var parsed Error
	if json.Unmarshal(body, &parsed) == nil && parsed.Error.Code != "" {
		e.Code = parsed.Error.Code
		e.Message = parsed.Error.Message
		return e
	}
	e.Code = codeForStatus(status)
	if len(body) > 0 && len(body) < 512 {
		e.Message = string(body)
	}
	return e
}

func codeForStatus(status int) ErrorCode {
	switch {
	case status == 400 || status == 422:
		return ErrorCodeInvalid
	case status == 401:
		return ErrorCodeUnauthenticated
	case status == 403:
		return ErrorCodeForbidden
	case status == 404:
		return ErrorCodeNotFound
	case status == 409:
		return ErrorCodeConflict
	case status == 429:
		return ErrorCodeRateLimited
	case status == 503:
		return ErrorCodeUnavailable
	default:
		return ErrorCodeInternal
	}
}
