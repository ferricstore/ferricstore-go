package ferricstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const platformCredentialResponseLimit = 1 << 20

// PlatformCredentialRequest says for which cluster of the FerricStore Platform
// you want a short-lived sign-in.
type PlatformCredentialRequest struct {
	// Organization is the name of the organization, needed when the token
	// belongs to more than one.
	Organization string
	// ClusterID is the UUID of the cluster. It is required.
	ClusterID string
	// TTL is how long the sign-in works, from one minute to one hour. 0 takes
	// the default of the Platform.
	TTL time.Duration
}

// PlatformCredential is a short-lived sign-in for one cluster. Your Platform
// token is never sent to the cluster itself.
type PlatformCredential struct {
	// Endpoint is the ferrics:// URL of the cluster, without the sign-in.
	Endpoint string
	// Username is the user for [WithNativeCredentials].
	Username string
	// Password is the password for [WithNativeCredentials]. Do not log it.
	Password string
	// ExpiresAt is when the sign-in stops working. Get a new one and a new
	// client before then.
	ExpiresAt time.Time
	// Namespace is the key prefix this sign-in may use.
	Namespace string
	// CredentialFingerprint identifies the sign-in in audit logs without giving
	// it away.
	CredentialFingerprint string
	// ClusterID is the UUID of the cluster it is for.
	ClusterID string
	// OrganizationID is the ID of the organization that owns the cluster.
	OrganizationID string
	// Principal is the user or service account the token belonged to.
	Principal string
	// PrincipalType says which of the two Principal is.
	PrincipalType string
}

// PlatformCredentialBroker trades a token of the FerricStore Platform for a
// short-lived sign-in to one cluster, so that no long-lived password has to be
// stored with a service. You do not need it for a server you run yourself.
type PlatformCredentialBroker struct {
	baseURL *url.URL
	client  *http.Client
}

// NewPlatformCredentialBroker returns a broker for the control plane at
// controlURL. The URL must be https://, except on the local machine. A nil
// client uses one with a 15-second timeout; redirects are refused in any case,
// so that the token cannot be sent elsewhere.
//
//	broker, err := ferricstore.NewPlatformCredentialBroker("https://platform.example.com", nil)
//	if err != nil {
//		return err
//	}
//	client, _, err := broker.NewClient(ctx, os.Getenv("FERRICSTORE_PLATFORM_TOKEN"),
//		ferricstore.PlatformCredentialRequest{ClusterID: "018f20dc-7c39-7f16-9fa8-7e807f9a0f48"})
func NewPlatformCredentialBroker(controlURL string, client *http.Client) (*PlatformCredentialBroker, error) {
	parsed, err := url.Parse(strings.TrimSpace(controlURL))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, errors.New("ferricstore platform control URL is invalid")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("ferricstore platform control URL must not contain credentials, query, or fragment")
	}
	if parsed.Scheme != "https" && (parsed.Scheme != "http" || !loopbackHost(parsed.Hostname())) {
		return nil, errors.New("ferricstore platform control URL must use HTTPS")
	}
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	copyURL := *parsed
	copyURL.Path = strings.TrimRight(copyURL.Path, "/")
	return &PlatformCredentialBroker{baseURL: &copyURL, client: client}, nil
}

// Exchange returns a short-lived sign-in for a cluster. bearerToken is a user
// token (fsp_user_...) or a service account token (fsp_sa_...). Use
// [PlatformCredentialBroker.NewClient] unless you connect in your own way.
//
//	broker, err := ferricstore.NewPlatformCredentialBroker("https://platform.example.com", nil)
//	if err != nil {
//		return err
//	}
//	credential, err := broker.Exchange(ctx, token, ferricstore.PlatformCredentialRequest{
//		Organization: "acme",
//		ClusterID:    "018f20dc-7c39-7f16-9fa8-7e807f9a0f48",
//		TTL:          15 * time.Minute,
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println("valid until", credential.ExpiresAt)
//
// A refusal is an error that names the HTTP status and the code of the
// Platform.
func (b *PlatformCredentialBroker) Exchange(
	ctx context.Context,
	bearerToken string,
	request PlatformCredentialRequest,
) (PlatformCredential, error) {
	if b == nil || b.baseURL == nil || b.client == nil {
		return PlatformCredential{}, errors.New("ferricstore platform credential broker is not configured")
	}
	if err := ctx.Err(); err != nil {
		return PlatformCredential{}, err
	}
	bearerToken = strings.TrimSpace(bearerToken)
	if bearerToken == "" {
		return PlatformCredential{}, errors.New("ferricstore platform bearer token is required")
	}
	request.ClusterID = strings.TrimSpace(request.ClusterID)
	if request.ClusterID == "" || strings.Contains(request.ClusterID, "/") {
		return PlatformCredential{}, errors.New("ferricstore platform cluster ID is invalid")
	}
	if request.TTL < 0 || request.TTL > time.Hour || (request.TTL > 0 && request.TTL < time.Minute) {
		return PlatformCredential{}, errors.New("ferricstore platform credential TTL must be between one minute and one hour")
	}

	payload := struct {
		Credential struct {
			Organization string `json:"organization,omitempty"`
			TTLSeconds   int64  `json:"ttl_seconds,omitempty"`
		} `json:"credential"`
	}{}
	payload.Credential.Organization = strings.TrimSpace(request.Organization)
	if request.TTL > 0 {
		payload.Credential.TTLSeconds = int64(request.TTL / time.Second)
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return PlatformCredential{}, fmt.Errorf("encode Platform credential request: %w", err)
	}

	endpoint := *b.baseURL
	endpoint.Path = b.baseURL.Path + "/api/v1/credential-exchange/clusters/" + url.PathEscape(request.ClusterID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return PlatformCredential{}, fmt.Errorf("create Platform credential request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+bearerToken)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")

	client := *b.client
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return errors.New("platform credential exchange redirects are not allowed")
	}
	response, err := client.Do(req)
	if err != nil {
		return PlatformCredential{}, fmt.Errorf("exchange Platform credential: %w", err)
	}
	defer func() { _ = response.Body.Close() }()

	responseBody, err := io.ReadAll(io.LimitReader(response.Body, platformCredentialResponseLimit+1))
	if err != nil {
		return PlatformCredential{}, fmt.Errorf("read Platform credential response: %w", err)
	}
	if len(responseBody) > platformCredentialResponseLimit {
		return PlatformCredential{}, errors.New("platform credential response exceeds one MiB")
	}
	if response.StatusCode != http.StatusCreated {
		return PlatformCredential{}, platformExchangeError(response.StatusCode, responseBody)
	}

	var decoded struct {
		Data struct {
			Endpoint              string `json:"endpoint"`
			Username              string `json:"username"`
			Password              string `json:"password"`
			ExpiresAt             string `json:"expires_at"`
			Namespace             string `json:"namespace"`
			CredentialFingerprint string `json:"credential_fingerprint"`
			ClusterID             string `json:"cluster_id"`
			OrganizationID        string `json:"organization_id"`
			Principal             string `json:"principal"`
			PrincipalType         string `json:"principal_type"`
		} `json:"data"`
	}
	if err := json.Unmarshal(responseBody, &decoded); err != nil {
		return PlatformCredential{}, errors.New("platform credential response is invalid JSON")
	}
	expiresAt, err := time.Parse(time.RFC3339Nano, decoded.Data.ExpiresAt)
	if err != nil || !expiresAt.After(time.Now()) {
		return PlatformCredential{}, errors.New("platform credential response has an invalid expiry")
	}
	if decoded.Data.Endpoint == "" || decoded.Data.Username == "" || decoded.Data.Password == "" {
		return PlatformCredential{}, errors.New("platform credential response is incomplete")
	}
	parsedEndpoint, err := parseFerricURL(decoded.Data.Endpoint)
	if err != nil || parsedEndpoint.CredentialsSet {
		return PlatformCredential{}, errors.New("platform credential response has an invalid FerricStore endpoint")
	}

	return PlatformCredential{
		Endpoint:              decoded.Data.Endpoint,
		Username:              decoded.Data.Username,
		Password:              decoded.Data.Password,
		ExpiresAt:             expiresAt,
		Namespace:             decoded.Data.Namespace,
		CredentialFingerprint: decoded.Data.CredentialFingerprint,
		ClusterID:             decoded.Data.ClusterID,
		OrganizationID:        decoded.Data.OrganizationID,
		Principal:             decoded.Data.Principal,
		PrincipalType:         decoded.Data.PrincipalType,
	}, nil
}

// NewClient gets a short-lived sign-in and returns a client that uses it, with
// the sign-in itself so that you know when to replace the client.
//
//	broker, err := ferricstore.NewPlatformCredentialBroker("https://platform.example.com", nil)
//	if err != nil {
//		return err
//	}
//	client, credential, err := broker.NewClient(ctx, token,
//		ferricstore.PlatformCredentialRequest{
//			ClusterID: "018f20dc-7c39-7f16-9fa8-7e807f9a0f48",
//			TTL:       time.Hour,
//		},
//		ferricstore.WithCodec(ferricstore.JSONCodec{}))
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	renewAt := credential.ExpiresAt.Add(-5 * time.Minute)
//	_ = renewAt
func (b *PlatformCredentialBroker) NewClient(
	ctx context.Context,
	bearerToken string,
	request PlatformCredentialRequest,
	opts ...ClientOption,
) (*Client, PlatformCredential, error) {
	credential, err := b.Exchange(ctx, bearerToken, request)
	if err != nil {
		return nil, PlatformCredential{}, err
	}
	opts = append(opts, WithNativeOptions(WithNativeCredentials(credential.Username, credential.Password)))
	client, err := NewClientFromURL(credential.Endpoint, opts...)
	if err != nil {
		return nil, PlatformCredential{}, err
	}
	return client, credential, nil
}

func platformExchangeError(status int, body []byte) error {
	var decoded struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &decoded)
	code := strings.TrimSpace(decoded.Error.Code)
	if code == "" {
		code = "request_failed"
	}
	return fmt.Errorf("platform credential exchange failed with status %d (%s)", status, code)
}

func loopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
