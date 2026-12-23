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

	"golang.org/x/crypto/ocsp"
)

func TestEncodeOCSPRequest(t *testing.T) {
	data := []byte("test data for OCSP request")
	encoded := encodeOCSPRequest(data)

	require_True(t, !strings.ContainsAny(encoded, "+/="))

	decodedURL, err := url.QueryUnescape(encoded)
	require_NoError(t, err)
	decodedData, err := base64.StdEncoding.DecodeString(decodedURL)
	require_NoError(t, err)
	require_Equal(t, string(decodedData), string(data))
}

func TestFetchOCSPResponsePostAndGetFallback(t *testing.T) {
	leaf, issuer, issuerKey := makeOCSPTestChain(t)
	postResponse := makeOCSPTestResponse(t, leaf, issuer, issuerKey)

	t.Run("PostSuccess", func(t *testing.T) {
		observations := make(chan ocspRequestObservation, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, readErr := io.ReadAll(r.Body)
			observations <- ocspRequestObservation{
				method:      r.Method,
				path:        r.URL.Path,
				contentType: r.Header.Get("Content-Type"),
				body:        body,
				err:         readErr,
			}
			if r.Method != http.MethodPost || r.URL.Path != "/ocsp/" {
				http.Error(w, "unexpected POST", http.StatusMethodNotAllowed)
				return
			}
			if readErr != nil {
				http.Error(w, "failed to read POST", http.StatusBadRequest)
				return
			}
			_, _ = w.Write(postResponse)
		}))
		defer server.Close()

		response := fetchOCSPTestResponse(t, server.URL+"/ocsp/", leaf, issuer)
		require_True(t, len(response) > 0)
		observation := <-observations
		require_NoError(t, observation.err)
		require_Equal(t, observation.method, http.MethodPost)
		require_Equal(t, observation.path, "/ocsp/")
		require_Equal(t, observation.contentType, "application/ocsp-request")
		require_True(t, len(observation.body) > 0)
	})

	t.Run("GetOnly", func(t *testing.T) {
		observations := make(chan string, 2)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			observations <- r.Method
			_, _ = w.Write(postResponse)
		}))
		defer server.Close()

		opts := NewOCSPPeerConfig()
		opts.RequestMethod = OCSPRequestMethodGet
		response, err := fetchOCSPTestResponseWithOptions(t, server.URL+"/ocsp", leaf, issuer, opts)
		require_NoError(t, err)
		require_True(t, len(response) > 0)
		require_Equal(t, <-observations, http.MethodGet)
		select {
		case method := <-observations:
			t.Fatalf("unexpected %s request", method)
		default:
		}
	})

	t.Run("PostOnly", func(t *testing.T) {
		observations := make(chan string, 2)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			observations <- r.Method
			http.Error(w, "POST is not supported", http.StatusMethodNotAllowed)
		}))
		defer server.Close()

		opts := NewOCSPPeerConfig()
		opts.RequestMethod = OCSPRequestMethodPost
		_, err := fetchOCSPTestResponseWithOptions(t, server.URL+"/ocsp", leaf, issuer, opts)
		if err == nil {
			t.Fatal("expected POST-only request to fail")
		}
		require_Equal(t, <-observations, http.MethodPost)
		select {
		case method := <-observations:
			t.Fatalf("unexpected %s fallback request", method)
		default:
		}
	})

	t.Run("GetFallback", func(t *testing.T) {
		observations := make(chan ocspRequestObservation, 2)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			observations <- ocspRequestObservation{method: r.Method, path: r.URL.Path}
			switch r.Method {
			case http.MethodPost:
				http.Error(w, "POST is not supported", http.StatusMethodNotAllowed)
			case http.MethodGet:
				_, _ = w.Write(postResponse)
			default:
				http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
			}
		}))
		defer server.Close()

		response := fetchOCSPTestResponse(t, server.URL+"/ocsp", leaf, issuer)
		require_True(t, len(response) > 0)
		postObservation := <-observations
		getObservation := <-observations
		require_Equal(t, postObservation.method, http.MethodPost)
		require_Equal(t, postObservation.path, "/ocsp")
		require_Equal(t, getObservation.method, http.MethodGet)
		require_True(t, strings.HasPrefix(getObservation.path, "/ocsp/"))
	})

	t.Run("MalformedPostFallsBackToGet", func(t *testing.T) {
		observations := make(chan ocspRequestObservation, 2)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			observations <- ocspRequestObservation{method: r.Method, path: r.URL.Path}
			if r.Method == http.MethodPost {
				_, _ = w.Write([]byte("not an OCSP response"))
				return
			}
			if r.Method == http.MethodGet {
				_, _ = w.Write(postResponse)
				return
			}
			http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
		}))
		defer server.Close()

		response := fetchOCSPTestResponse(t, server.URL+"/ocsp", leaf, issuer)
		require_True(t, len(response) > 0)
		postObservation := <-observations
		getObservation := <-observations
		require_Equal(t, postObservation.method, http.MethodPost)
		require_Equal(t, getObservation.method, http.MethodGet)
	})
}

type ocspRequestObservation struct {
	method      string
	path        string
	contentType string
	body        []byte
	err         error
}

func makeOCSPTestChain(t *testing.T) (*x509.Certificate, *x509.Certificate, *rsa.PrivateKey) {
	t.Helper()

	issuerKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require_NoError(t, err)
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
	require_NoError(t, err)
	issuer, err := x509.ParseCertificate(issuerDER)
	require_NoError(t, err)

	leafKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require_NoError(t, err)
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "OCSP Test Leaf"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, issuer, &leafKey.PublicKey, issuerKey)
	require_NoError(t, err)
	leaf, err := x509.ParseCertificate(leafDER)
	require_NoError(t, err)
	return leaf, issuer, issuerKey
}

func makeOCSPTestResponse(t *testing.T, leaf, issuer *x509.Certificate, issuerKey *rsa.PrivateKey) []byte {
	t.Helper()

	response, err := ocsp.CreateResponse(issuer, issuer, ocsp.Response{
		Status:       ocsp.Good,
		SerialNumber: leaf.SerialNumber,
		ProducedAt:   time.Now().Add(-time.Minute),
		ThisUpdate:   time.Now().Add(-time.Minute),
		NextUpdate:   time.Now().Add(time.Hour),
	}, issuerKey)
	require_NoError(t, err)
	return response
}

func fetchOCSPTestResponse(t *testing.T, responderURL string, leaf, issuer *x509.Certificate) []byte {
	t.Helper()

	response, err := fetchOCSPTestResponseWithOptions(t, responderURL, leaf, issuer, NewOCSPPeerConfig())
	require_NoError(t, err)
	return response
}

func fetchOCSPTestResponseWithOptions(t *testing.T, responderURL string, leaf, issuer *x509.Certificate, opts *OCSPPeerConfig) ([]byte, error) {
	t.Helper()

	u, err := url.Parse(responderURL)
	require_NoError(t, err)
	endpoints := []*url.URL{u}
	link := &ChainLink{
		Leaf:             leaf,
		Issuer:           issuer,
		OCSPWebEndpoints: &endpoints,
	}
	log := &Log{Debugf: func(string, ...any) {}}
	return FetchOCSPResponse(link, opts, log)
}

func require_True(t testing.TB, value bool) {
	t.Helper()
	if !value {
		t.Fatalf("require true, but got false")
	}
}

func require_NoError(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("require no error, but got: %v", err)
	}
}

func require_Equal[T comparable](t testing.TB, actual, expected T) {
	t.Helper()
	if actual != expected {
		t.Fatalf("require %T equal, but got: %v != %v", actual, actual, expected)
	}
}
