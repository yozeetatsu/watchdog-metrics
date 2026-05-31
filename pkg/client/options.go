package client

import (
	"crypto/tls"
	"net/http"
	"time"
)

type ClientOption func(*Client)

func WithTimeout(timeout time.Duration) ClientOption {
	return func(c *Client) {
		c.timeout = timeout
		c.httpClient.Timeout = timeout
	}
}

func WithHTTPClient(client *http.Client) ClientOption {
	return func(c *Client) {
		c.httpClient = client
	}
}

func WithTLS(config *tls.Config) ClientOption {
	return func(c *Client) {
		transport := &http.Transport{
			TLSClientConfig: config,
		}
		c.httpClient.Transport = transport
	}
}

func WithInsecureSkipVerify() ClientOption {
	return func(c *Client) {
		transport := &http.Transport{
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true,
			},
		}
		c.httpClient.Transport = transport
	}
}

func WithRetry(maxRetries int, retryDelay time.Duration) ClientOption {
	return func(c *Client) {
	}
}

func WithUserAgent(userAgent string) ClientOption {
	return func(c *Client) {
	}
}

func WithHeaders(headers map[string]string) ClientOption {
	return func(c *Client) {
	}
}

func WithBasicAuth(username, password string) ClientOption {
	return func(c *Client) {
	}
}

func WithBearerToken(token string) ClientOption {
	return func(c *Client) {
		c.apiKey = token
	}
}

func WithCompression() ClientOption {
	return func(c *Client) {
	}
}

func WithMaxIdleConns(n int) ClientOption {
	return func(c *Client) {
		if transport, ok := c.httpClient.Transport.(*http.Transport); ok {
			transport.MaxIdleConns = n
		}
	}
}

func WithMaxIdleConnsPerHost(n int) ClientOption {
	return func(c *Client) {
		if transport, ok := c.httpClient.Transport.(*http.Transport); ok {
			transport.MaxIdleConnsPerHost = n
		}
	}
}

func WithIdleConnTimeout(timeout time.Duration) ClientOption {
	return func(c *Client) {
		if transport, ok := c.httpClient.Transport.(*http.Transport); ok {
			transport.IdleConnTimeout = timeout
		}
	}
}

func WithResponseHeaderTimeout(timeout time.Duration) ClientOption {
	return func(c *Client) {
		if transport, ok := c.httpClient.Transport.(*http.Transport); ok {
			transport.ResponseHeaderTimeout = timeout
		}
	}
}

func WithExpectContinueTimeout(timeout time.Duration) ClientOption {
	return func(c *Client) {
		if transport, ok := c.httpClient.Transport.(*http.Transport); ok {
			transport.ExpectContinueTimeout = timeout
		}
	}
}

func WithDisableKeepAlives() ClientOption {
	return func(c *Client) {
		if transport, ok := c.httpClient.Transport.(*http.Transport); ok {
			transport.DisableKeepAlives = true
		}
	}
}

func WithDisableCompression() ClientOption {
	return func(c *Client) {
		if transport, ok := c.httpClient.Transport.(*http.Transport); ok {
			transport.DisableCompression = true
		}
	}
}

func WithProxy(proxyURL string) ClientOption {
	return func(c *Client) {
	}
}

func WithRoundTripper(rt http.RoundTripper) ClientOption {
	return func(c *Client) {
		c.httpClient.Transport = rt
	}
}
