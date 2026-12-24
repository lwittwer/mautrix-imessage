package bluebubbles

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"strings"

	"go.mau.fi/mautrix-imessage/imessage"
)

// maxErrorBodyBytes bounds how much of a non-2xx response body is read for the error message.
const maxErrorBodyBytes = 4096

type httpClientKind int

const (
	clientDefault httpClientKind = iota // 30s, for ordinary API calls
	clientProbe                         // 5s, for capability and chat-existence probes
	clientSend                          // 2m, for sends that Messages.app may take a while to accept
	clientMedia                         // 2m, for uploads and downloads of attachments
)

func (bb *blueBubbles) client(kind httpClientKind) *http.Client {
	switch kind {
	case clientProbe:
		return bb.probeHTTPClient
	case clientSend:
		return bb.sendHTTPClient
	case clientMedia:
		return bb.mediaHTTPClient
	case clientDefault:
	}
	return bb.httpClient
}

// apiResponse is the envelope every BlueBubbles REST endpoint returns.
type apiResponse[T any] struct {
	Status   int64        `json:"status"`
	Message  string       `json:"message"`
	Data     T            `json:"data"`
	Metadata PageMetadata `json:"metadata,omitzero"`
	Error    any          `json:"error,omitempty"`
}

// statusResponse is a response whose data the bridge doesn't read.
type statusResponse = apiResponse[any]

// apiRequest describes one call to the BlueBubbles REST API.
type apiRequest struct {
	method string
	path   string
	query  map[string]string
	// body is JSON-encoded, unless it is a form.
	body   any
	client httpClientKind
	// send marks a request that may have reached Messages.app even if it timed
	// out, so timeouts are reported as imessage.ErrSendTimeout.
	send bool
	// unlocked skips bbRequestLock, so probes, read receipts and attachment
	// downloads never wait behind a slow send (and vice versa).
	unlocked bool
	// quiet leaves logging failures to the caller.
	quiet bool
	// ctx defaults to the connector's lifetime context.
	ctx context.Context
	// maxBody caps how much of a successful response is read (0: no cap).
	maxBody int64
	// allowEmpty accepts an empty 2xx body, leaving the target untouched.
	// Every other endpoint must answer with a JSON envelope, so an empty body
	// can't pass for an empty result (e.g. no Private API, no history).
	allowEmpty bool
}

// errEmptyResponse reports a 2xx response with no body where one is required.
var errEmptyResponse = errors.New("empty response body")

// form is a multipart/form-data body with one file part.
type form struct {
	fields   map[string]string
	fileKey  string
	fileName string
	file     io.ReaderAt
	fileSize int64
}

// formBody is an encoded form. The file is read as it's sent, so one on disk
// is never held in memory.
type formBody struct {
	head, tail  []byte
	file        io.ReaderAt
	fileSize    int64
	contentType string
}

func (b *formBody) size() int64 {
	return int64(len(b.head)) + b.fileSize + int64(len(b.tail))
}

// reader returns a new reader of the whole body, independent of earlier ones.
func (b *formBody) reader() io.ReadCloser {
	return io.NopCloser(io.MultiReader(
		bytes.NewReader(b.head), io.NewSectionReader(b.file, 0, b.fileSize), bytes.NewReader(b.tail)))
}

// call sends r and decodes the response envelope.
func call[T any](bb *blueBubbles, r apiRequest) (apiResponse[T], error) {
	var res apiResponse[T]
	err := bb.do(r, &res)
	return res, err
}

// do sends r and decodes the response body into target.
func (bb *blueBubbles) do(r apiRequest, target any) error {
	resp, err := bb.open(r)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	var reader io.Reader = resp.Body
	if r.maxBody > 0 {
		reader = io.LimitReader(resp.Body, r.maxBody)
	}
	body, err := io.ReadAll(reader)
	if err != nil {
		return bb.requestFailed(r, err)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		if r.allowEmpty {
			return nil
		}
		return bb.requestFailed(r, errEmptyResponse)
	}
	if err := json.Unmarshal(body, target); err != nil {
		return bb.requestFailed(r, fmt.Errorf("failed to decode response: %w", err))
	}
	return nil
}

// open sends r and returns the response when its status is 2xx. The caller
// must close the body. Every returned error is sanitized.
func (bb *blueBubbles) open(r apiRequest) (*http.Response, error) {
	req, err := bb.newRequest(r)
	if err != nil {
		return nil, bb.requestFailed(r, err)
	}
	if !r.unlocked {
		bb.bbRequestLock.Lock()
	}
	resp, err := bb.client(r.client).Do(req)
	if !r.unlocked {
		bb.bbRequestLock.Unlock()
	}
	if err != nil {
		return nil, bb.requestFailed(r, err)
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp, nil
	}
	defer resp.Body.Close()
	snippet, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	if err != nil {
		return nil, bb.requestFailed(r, err)
	}
	return nil, bb.requestFailed(r, newHTTPStatusError(r.method, r.path, resp.StatusCode, snippet))
}

func (bb *blueBubbles) newRequest(r apiRequest) (*http.Request, error) {
	reqURL, err := bb.apiURL(r.path, r.query)
	if err != nil {
		return nil, err
	}
	var body io.Reader
	var upload *formBody
	contentType := ""
	switch b := r.body.(type) {
	case nil:
		if r.method != http.MethodGet {
			contentType = "application/json"
		}
	case form:
		upload, err = b.encode()
		if err != nil {
			return nil, err
		}
		body, contentType = upload.reader(), upload.contentType
	default:
		payload, err := json.Marshal(b)
		if err != nil {
			return nil, err
		}
		body, contentType = bytes.NewReader(payload), "application/json"
	}
	ctx := r.ctx
	if ctx == nil {
		ctx = bb.context()
	}
	req, err := http.NewRequestWithContext(ctx, r.method, reqURL, body)
	if err != nil {
		return nil, err
	}
	if upload != nil {
		// net/http only works these out for in-memory bodies.
		req.ContentLength = upload.size()
		req.GetBody = func() (io.ReadCloser, error) { return upload.reader(), nil }
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	return req, nil
}

func (f form) encode() (*formBody, error) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	for key, value := range f.fields {
		if err := w.WriteField(key, value); err != nil {
			return nil, err
		}
	}
	fileName := f.fileName
	if fileName == "" {
		fileName = "attachment"
	}
	if _, err := w.CreateFormFile(f.fileKey, fileName); err != nil {
		return nil, err
	}
	// The file goes here, between its part header and the closing boundary.
	headLen := buf.Len()
	if err := w.Close(); err != nil {
		return nil, err
	}
	return &formBody{
		head:        buf.Bytes()[:headLen],
		tail:        buf.Bytes()[headLen:],
		file:        f.file,
		fileSize:    f.fileSize,
		contentType: w.FormDataContentType(),
	}, nil
}

// requestFailed sanitizes err, marks send timeouts, and logs the failure
// unless the request is quiet or the connector is stopping.
func (bb *blueBubbles) requestFailed(r apiRequest, err error) error {
	err = bb.sanitizeError(err)
	if r.send && isTimeoutError(err) {
		err = fmt.Errorf("%w: %w", imessage.ErrSendTimeout, err)
	}
	if !r.quiet && bb.context().Err() == nil {
		bb.log.Warn().Err(err).Str("method", r.method).Str("path", r.path).Msg("BlueBubbles request failed")
	}
	return err
}

func joinBasePath(basePath, relPath string) string {
	base := strings.TrimRight(basePath, "/")
	rel := strings.TrimLeft(relPath, "/")
	if base == "" {
		return "/" + rel
	}
	return base + "/" + rel
}

// serverURL parses bluebubbles_url and checks it uses one of the given schemes.
func (bb *blueBubbles) serverURL(schemes ...string) (*url.URL, error) {
	rawURL := strings.TrimSpace(bb.bridge.GetConnectorConfig().BlueBubblesURL)
	if rawURL == "" {
		return nil, errors.New("bluebubbles_url is not configured")
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid bluebubbles_url: %w", err)
	}
	ok := false
	for _, scheme := range schemes {
		ok = ok || u.Scheme == scheme
	}
	if !ok {
		return nil, fmt.Errorf("unsupported bluebubbles_url scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, errors.New("invalid bluebubbles_url: missing host")
	}
	return u, nil
}

func (bb *blueBubbles) apiURL(path string, queryParams map[string]string) (string, error) {
	u, err := bb.serverURL("http", "https")
	if err != nil {
		return "", err
	}
	u.Path = joinBasePath(u.Path, path)
	q := u.Query()
	q.Set("password", bb.bridge.GetConnectorConfig().BlueBubblesPassword)
	for key, value := range queryParams {
		q.Add(key, value)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

type HTTPStatusError struct {
	Method     string
	Path       string
	StatusCode int
	Body       string
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("BlueBubbles %s %s returned HTTP %d: %s", e.Method, e.Path, e.StatusCode, e.Body)
}

func newHTTPStatusError(method, path string, status int, body []byte) *HTTPStatusError {
	snippet := strings.TrimSpace(string(body))
	if len(snippet) > 256 {
		snippet = snippet[:256] + "..."
	}
	return &HTTPStatusError{Method: method, Path: path, StatusCode: status, Body: snippet}
}

// statusError reports a response envelope whose status isn't 200 as a failure
// to do action. The server's message is redacted like any other error.
func (bb *blueBubbles) statusError(action string, status int64, message string) error {
	return bb.sanitizeError(fmt.Errorf("could not %s (status %d: %s)", action, status, message))
}

type redactedError struct {
	msg   string
	cause error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.cause }
func (e *redactedError) Timeout() bool { return isTimeoutError(e.cause) }

func isTimeoutError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func redactSecret(s, secret string) string {
	if s == "" || secret == "" {
		return s
	}
	s = strings.ReplaceAll(s, secret, "REDACTED")
	if escaped := url.QueryEscape(secret); escaped != secret {
		s = strings.ReplaceAll(s, escaped, "REDACTED")
	}
	return s
}

func redactURLString(rawURL, secret string) string {
	u, err := url.Parse(rawURL)
	if err == nil {
		q := u.Query()
		changed := false
		for _, key := range []string{"password", "guid", "token"} {
			if q.Has(key) {
				q.Set(key, "REDACTED")
				changed = true
			}
		}
		if changed {
			u.RawQuery = q.Encode()
			rawURL = u.String()
		}
	}
	return redactSecret(rawURL, secret)
}

// sanitizeError redacts bluebubbles_password from err while keeping its
// Timeout() behaviour.
func (bb *blueBubbles) sanitizeError(err error) error {
	if err == nil {
		return nil
	}
	secret := bb.bridge.GetConnectorConfig().BlueBubblesPassword

	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		sanitizedInner := urlErr.Err
		if sanitizedInner != nil {
			innerMsg := redactSecret(sanitizedInner.Error(), secret)
			if innerMsg != sanitizedInner.Error() {
				sanitizedInner = &redactedError{msg: innerMsg, cause: sanitizedInner}
			}
		}
		return &url.Error{
			Op:  urlErr.Op,
			URL: redactURLString(urlErr.URL, secret),
			Err: sanitizedInner,
		}
	}

	msg := err.Error()
	redacted := redactSecret(msg, secret)
	if redacted != msg {
		return &redactedError{msg: redacted, cause: err}
	}
	return err
}
