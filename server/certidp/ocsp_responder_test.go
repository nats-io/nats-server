package certidp

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestEncodeOCSPRequest(t *testing.T) {
	data := []byte("test data for OCSP request")
	encoded := encodeOCSPRequest(data)

	if strings.ContainsAny(encoded, "+/=") {
		t.Errorf("URL contains unescaped characters: %s", encoded)
	}

	decodedURL, err := url.QueryUnescape(encoded)
	if err != nil {
		t.Errorf("failed to url-decode request: %v", err)
	}
	decodedData, err := base64.StdEncoding.DecodeString(decodedURL)
	if err != nil {
		t.Errorf("failed to base64-decode request: %v", err)
	}
	if string(decodedData) != string(data) {
		t.Errorf("Decoded data does not match original: got %s, want %s", decodedData, data)
	}
}

func TestFetchOCSPResponsePostAndGetFallback(t *testing.T) {
	leaf, issuer := makeOCSPTestChain(t)

	t.Run("PostSuccess", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				t.Errorf("expected POST, got %s", r.Method)
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			if r.Header.Get("Content-Type") != "application/ocsp-request" {
				t.Errorf("unexpected content type: %s", r.Header.Get("Content-Type"))
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("failed to read POST body: %v", err)
			}
			if len(body) == 0 {
				t.Error("POST body is empty")
			}
			_, _ = w.Write([]byte("post-response"))
		}))
		defer server.Close()

		response := fetchOCSPTestResponse(t, server.URL+"/ocsp", leaf, issuer)
		if string(response) != "post-response" {
			t.Errorf("unexpected response: %q", response)
		}
	})

	t.Run("GetFallback", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodPost:
				http.Error(w, "POST is not supported", http.StatusMethodNotAllowed)
			case http.MethodGet:
				if !strings.HasPrefix(r.URL.Path, "/ocsp/") {
					t.Errorf("unexpected GET path: %s", r.URL.Path)
				}
				_, _ = w.Write([]byte("get-response"))
			default:
				http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
			}
		}))
		defer server.Close()

		response := fetchOCSPTestResponse(t, server.URL+"/ocsp", leaf, issuer)
		if string(response) != "get-response" {
			t.Errorf("unexpected response: %q", response)
		}
	})
}

func makeOCSPTestChain(t *testing.T) (*x509.Certificate, *x509.Certificate) {
	t.Helper()

	issuerKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("failed to generate issuer key: %v", err)
	}
	issuerTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "OCSP Test Issuer"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	issuerDER, err := x509.CreateCertificate(rand.Reader, issuerTemplate, issuerTemplate, &issuerKey.PublicKey, issuerKey)
	if err != nil {
		t.Fatalf("failed to create issuer certificate: %v", err)
	}
	issuer, err := x509.ParseCertificate(issuerDER)
	if err != nil {
		t.Fatalf("failed to parse issuer certificate: %v", err)
	}

	leafKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("failed to generate leaf key: %v", err)
	}
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "OCSP Test Leaf"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, issuer, &leafKey.PublicKey, issuerKey)
	if err != nil {
		t.Fatalf("failed to create leaf certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatalf("failed to parse leaf certificate: %v", err)
	}
	return leaf, issuer
}

func fetchOCSPTestResponse(t *testing.T, responderURL string, leaf, issuer *x509.Certificate) []byte {
	t.Helper()

	u, err := url.Parse(responderURL)
	if err != nil {
		t.Fatalf("failed to parse responder URL: %v", err)
	}
	endpoints := []*url.URL{u}
	link := &ChainLink{
		Leaf:             leaf,
		Issuer:           issuer,
		OCSPWebEndpoints: &endpoints,
	}
	log := &Log{Debugf: func(string, ...any) {}}
	response, err := FetchOCSPResponse(link, NewOCSPPeerConfig(), log)
	if err != nil {
		t.Fatalf("FetchOCSPResponse failed: %v", err)
	}
	return response
}
