// Copyright 2023-2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package certidp

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"golang.org/x/crypto/ocsp"
)

// ErrInvalidOCSPResponse identifies an unusable response from an OCSP responder.
var ErrInvalidOCSPResponse = errors.New("invalid OCSP response")

func FetchOCSPResponse(link *ChainLink, opts *OCSPPeerConfig, log *Log) ([]byte, error) {
	if link == nil || link.Leaf == nil || link.Issuer == nil || opts == nil || log == nil {
		return nil, errors.New(ErrInvalidChainlink)
	}

	timeout := time.Duration(opts.Timeout * float64(time.Second))
	if timeout <= 0*time.Second {
		timeout = DefaultOCSPResponderTimeout
	}

	getRequestBytes := func(u string, hc *http.Client) ([]byte, error) {
		resp, err := hc.Get(u)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf(ErrBadResponderHTTPStatus, resp.StatusCode)
		}
		return io.ReadAll(resp.Body)
	}

	postRequestBytes := func(u string, reqDER []byte, hc *http.Client) ([]byte, error) {
		resp, err := hc.Post(u, "application/ocsp-request", bytes.NewReader(reqDER))
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf(ErrBadResponderHTTPStatus, resp.StatusCode)
		}
		return io.ReadAll(resp.Body)
	}

	// Request documentation:
	// https://tools.ietf.org/html/rfc6960#appendix-A.1

	reqDER, err := ocsp.CreateRequest(link.Leaf, link.Issuer, nil)
	if err != nil {
		return nil, err
	}

	if link.OCSPWebEndpoints == nil {
		return nil, errors.New(ErrNoAvailOCSPServers)
	}
	responders := *link.OCSPWebEndpoints

	if len(responders) == 0 {
		return nil, errors.New(ErrNoAvailOCSPServers)
	}

	isUsableOCSPResponse := func(raw []byte) error {
		if len(raw) == 0 {
			return fmt.Errorf("%w: empty response", ErrInvalidOCSPResponse)
		}
		if _, err := ocsp.ParseResponseForCert(raw, link.Leaf, link.Issuer); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidOCSPResponse, err)
		}
		return nil
	}

	var raw []byte
	var validationErr error
	var reqEnc string
	hc := &http.Client{
		Timeout: timeout,
	}
	method := opts.RequestMethod
	if method == "" {
		method = OCSPRequestMethodAuto
	}
	switch method {
	case OCSPRequestMethodAuto, OCSPRequestMethodGet, OCSPRequestMethodPost:
	default:
		return nil, fmt.Errorf("invalid OCSP request method %q", method)
	}
	for _, u := range responders {
		postURL := u.String()
		log.Debugf(DbgMakingCARequest, postURL)
		getURL := strings.TrimSuffix(postURL, "/")

		if method != OCSPRequestMethodGet {
			raw, err = postRequestBytes(postURL, reqDER, hc)
			if err == nil {
				err = isUsableOCSPResponse(raw)
				if err != nil {
					validationErr = err
				}
			}
		}

		if method == OCSPRequestMethodGet || (method == OCSPRequestMethodAuto && err != nil) {
			if reqEnc == "" {
				reqEnc = encodeOCSPRequest(reqDER)
			}
			raw, err = getRequestBytes(fmt.Sprintf("%s/%s", getURL, reqEnc), hc)
			if err == nil {
				err = isUsableOCSPResponse(raw)
				if err != nil {
					validationErr = err
				}
			}
		}
		if err == nil {
			break
		}
	}
	if err != nil {
		if validationErr != nil {
			return nil, fmt.Errorf(ErrFailedWithAllRequests, validationErr)
		}
		return nil, fmt.Errorf(ErrFailedWithAllRequests, err)
	}

	return raw, nil
}

// encodeOCSPRequest encodes the OCSP request in base64 and URL-encodes it.
// This is needed to fulfill the OCSP responder's requirements for the request format. (X.690)
func encodeOCSPRequest(reqDER []byte) string {
	reqEnc := base64.StdEncoding.EncodeToString(reqDER)
	return url.QueryEscape(reqEnc)
}
