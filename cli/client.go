/*
 * Warp (C) 2019-2020 MinIO, Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package cli

import (
	"bufio"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/minio/cli"
	"github.com/minio/madmin-go/v4"
	"github.com/minio/mc/pkg/probe"
	md5simd "github.com/minio/md5-simd"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/pkg/v3/certs"
	"github.com/minio/pkg/v3/console"
	"github.com/minio/pkg/v3/ellipses"
	"github.com/minio/warp/pkg"
	"github.com/minio/warp/pkg/iceberg"
)

type hostSelectType string

const (
	hostSelectTypeRoundrobin hostSelectType = "roundrobin"
	hostSelectTypeWeighed    hostSelectType = "weighed"
)

// hostPair holds a resolved host and the original hostname it was resolved from.
// originalHost is "" when --resolve-host is not used (no pinning needed).
type hostPair struct {
	resolved     string // IP:port to dial
	originalHost string // original hostname (for S3 signing + SNI)
}

// clientPool hands out the clients of one benchmark run and answers what a
// --resolve-host client cannot report itself: the IP it dials and the pinned
// transport it uses. The lookup is scoped to the pool, so a `warp client`
// worker that runs many benchmarks does not keep every past run's clients and
// transports alive.
type clientPool struct {
	// Next returns a client to use and the function to call when done with it.
	Next func() (cl *minio.Client, done func())

	// pinned holds the --resolve-host clients of this pool. It is filled while
	// the pool is built and only read afterwards, so it needs no locking.
	pinned map[*minio.Client]pinnedClient
}

// Endpoint returns the endpoint URL with the resolved IP for a --resolve-host
// client, or "" for any other client.
func (p *clientPool) Endpoint(cl *minio.Client) string {
	return p.pinned[cl].endpoint
}

// Transport returns the pinned transport of a --resolve-host client, or nil
// for any other client.
func (p *clientPool) Transport(cl *minio.Client) http.RoundTripper {
	return p.pinned[cl].transport
}

func newClientPool(ctx *cli.Context) *clientPool {
	pool := &clientPool{pinned: map[*minio.Client]pinnedClient{}}
	pairs := parseHostPairs(ctx.String("host"), ctx.Bool("resolve-host"))
	if ctx.Bool("resolve-host") {
		warnResolveHostProxy(pairs, ctx.Bool("tls") || ctx.Bool("ktls"))
		if ctx.String("rdma") != "" {
			console.Infoln("Warning: with --rdma, --resolve-host connects to the resolved IPs as endpoints; " +
				"TLS SNI and request signing use the IP, so TLS may need --insecure")
		}
	}

	// newPooled creates a client and, with --resolve-host, records what it is
	// pinned to, so its operations can be attributed to the resolved IP and
	// presigned POSTs can reuse its transport.
	newPooled := func(p hostPair) *minio.Client {
		cl, transport, err := getClient(ctx, p.resolved, p.originalHost)
		fatalIf(probe.NewError(err), "Unable to create MinIO client")
		if p.originalHost != "" {
			pool.record(cl, p.resolved, transport)
		}
		return cl
	}

	switch len(pairs) {
	case 0:
		fatalIf(probe.NewError(errors.New("no host defined")), "Unable to create MinIO client")
	case 1:
		cl := newPooled(pairs[0])
		pool.Next = func() (*minio.Client, func()) {
			return cl, func() {}
		}
		return pool
	}
	hostSelect := hostSelectType(ctx.String("host-select"))
	switch hostSelect {
	case hostSelectTypeRoundrobin:
		// Do round-robin.
		var current int
		var mu sync.Mutex
		clients := make([]*minio.Client, len(pairs))
		for i := range pairs {
			clients[i] = newPooled(pairs[i])
		}
		pool.Next = func() (*minio.Client, func()) {
			mu.Lock()
			now := current % len(clients)
			current++
			mu.Unlock()
			return clients[now], func() {}
		}
		return pool
	case hostSelectTypeWeighed:
		// Keep track of handed out clients.
		// Select random between the clients that have the fewest handed out.
		var mu sync.Mutex
		clients := make([]*minio.Client, len(pairs))
		for i := range pairs {
			clients[i] = newPooled(pairs[i])
		}
		running := make([]int, len(pairs))
		lastFinished := make([]time.Time, len(pairs))
		{
			// Start with a random host
			now := time.Now()
			off := rand.New(rand.NewSource(time.Now().UnixNano())).Intn(len(pairs))
			for i := range lastFinished {
				lastFinished[i] = now.Add(time.Duration(i + off%len(pairs)))
			}
		}
		find := func() int {
			minSize := math.MaxInt32
			for _, n := range running {
				if n < minSize {
					minSize = n
				}
			}
			earliest := time.Now().Add(time.Second)
			earliestIdx := 0
			for i, n := range running {
				if n == minSize {
					if lastFinished[i].Before(earliest) {
						earliest = lastFinished[i]
						earliestIdx = i
					}
				}
			}
			return earliestIdx
		}
		pool.Next = func() (*minio.Client, func()) {
			mu.Lock()
			idx := find()
			running[idx]++
			mu.Unlock()
			return clients[idx], func() {
				mu.Lock()
				lastFinished[idx] = time.Now()
				running[idx]--
				if running[idx] < 0 {
					// Will happen if done is called twice.
					panic("client running index < 0")
				}
				mu.Unlock()
			}
		}
		return pool
	}
	console.Fatalln("unknown host-select:", hostSelect)
	return nil
}

// detectLocalIP returns the local IP that the OS would use to reach host.
// It uses the UDP routing trick (no packets are sent).
func detectLocalIP(host string) string {
	h, _, err := net.SplitHostPort(host)
	if err != nil || h == "" {
		h = host
	}
	// net.JoinHostPort brackets IPv6 addresses; "::1"+":9" would be invalid.
	conn, err := net.Dial("udp", net.JoinHostPort(h, "9"))
	if err != nil {
		return ""
	}
	defer conn.Close()
	return conn.LocalAddr().(*net.UDPAddr).IP.String()
}

// getClient creates a client with the specified host and the options set in the context.
// host is the resolved IP:port to dial; originalHost is the logical hostname for S3 signing
// and SNI (empty when --resolve-host is not used).
// It also returns the transport the client was given, for requests made on its
// behalf outside minio-go.
func getClient(ctx *cli.Context, host, originalHost string) (*minio.Client, http.RoundTripper, error) {
	var creds *credentials.Credentials
	localIP := clientListenIP
	if localIP == "" {
		localIP = detectLocalIP(host)
	}
	endpoint := clientEndpoint(host, originalHost, ctx.String("rdma") != "")
	transport := clientTransportWithLocalIP(ctx, localIP, host, originalHost)
	switch strings.ToUpper(ctx.String("signature")) {
	case "S3V4":
		// if Signature version '4' use NewV4 directly.
		creds = credentials.NewStaticV4(ctx.String("access-key"), ctx.String("secret-key"), ctx.String("session-token"))
	case "S3V2":
		// if Signature version '2' use NewV2 directly.
		creds = credentials.NewStaticV2(ctx.String("access-key"), ctx.String("secret-key"), "")
	case "IAM":
		creds = credentials.NewChainCredentials([]credentials.Provider{
			&credentials.EnvAWS{},
			&credentials.EnvMinio{},
			&credentials.IAM{
				Client: &http.Client{
					Transport: transport,
				},
			},
		})
	case "STS_WEB_TOKEN":
		var err error
		proto := "http"
		if ctx.Bool("tls") || ctx.Bool("ktls") {
			proto = "https"
		}
		stsEndPoint := fmt.Sprintf("%s://%s", proto, endpoint)
		creds, err = credentials.NewSTSWebIdentity(stsEndPoint, func() (*credentials.WebIdentityToken, error) {
			stsToken := ctx.String("sts-web-token")
			if stsTokenFile, hasFilePrefix := strings.CutPrefix(stsToken, "file:"); hasFilePrefix {
				data, err := os.ReadFile(stsTokenFile)
				if err != nil {
					return nil, err
				}
				stsToken = strings.TrimSpace(string(data))
			}
			return &credentials.WebIdentityToken{Token: stsToken}, nil
		}, func(i *credentials.STSWebIdentity) {
			// Use warp's transport, so the STS call honors --insecure, custom
			// CAs and the source-IP binding, and is pinned like the client's
			// own requests when --resolve-host is used. Without this it would
			// go through minio-go's default client.
			i.Client = &http.Client{Transport: transport}
		})
		if err != nil {
			return nil, nil, err
		}

	default:
		fatal(probe.NewError(errors.New("unknown signature method. S3V2, S3V4, IAM and STS_WEB_TOKEN are available")), strings.ToUpper(ctx.String("signature")))
	}
	lookup := minio.BucketLookupAuto
	if ctx.String("lookup") == "host" {
		lookup = minio.BucketLookupDNS
	} else if ctx.String("lookup") == "path" {
		lookup = minio.BucketLookupPath
	}
	cl, err := minio.New(endpoint, &minio.Options{
		Creds:           creds,
		Secure:          ctx.Bool("tls") || ctx.Bool("ktls"),
		Region:          ctx.String("region"),
		BucketLookup:    lookup,
		CustomMD5:       md5simd.NewServer().NewHash,
		Transport:       transport,
		TrailingHeaders: useTrailingHeaders.Load(),
		EnableRDMA:      ctx.String("rdma") != "",
	})
	if err != nil {
		return nil, nil, err
	}
	cl.SetAppInfo(appName, pkg.Version)

	if ctx.Bool("debug") {
		cl.TraceOn(os.Stderr)
	}

	return cl, transport, nil
}

// pinnedClient is what a --resolve-host client cannot report itself: its
// minio endpoint is the shared hostname, but it dials one resolved IP.
type pinnedClient struct {
	endpoint  string            // endpoint URL with the resolved IP, e.g. https://10.0.0.1:9000
	transport http.RoundTripper // the client's pinned transport
}

// record remembers the resolved address and transport of cl, so operations can
// be attributed to the IP (per-host analysis, atomic's cross-host reads) and
// presigned POSTs can use the pinned transport. Only called while the pool is
// being built, before any client is handed out.
func (p *clientPool) record(cl *minio.Client, resolved string, transport http.RoundTripper) {
	u := *cl.EndpointURL()
	host := resolved
	if ip := net.ParseIP(host); ip != nil && ip.To4() == nil {
		host = "[" + host + "]" // bare IPv6 without a port
	}
	u.Host = host
	p.pinned[cl] = pinnedClient{endpoint: u.String(), transport: transport}
}

func clientTransport(ctx *cli.Context) http.RoundTripper {
	return clientTransportWithLocalIP(ctx, "", "", "")
}

// clientTransportWithLocalIP creates a transport that binds outbound connections
// to localIP (empty string means no binding, OS picks the source address).
// When resolvedHost and originalHost are both non-empty, the transport also rewrites
// dial addresses from originalHost to resolvedHost and sets TLS SNI from originalHost.
func clientTransportWithLocalIP(ctx *cli.Context, localIP, resolvedHost, originalHost string) http.RoundTripper {
	switch {
	case ctx.Bool("ktls"):
		return clientTransportKTLS(ctx, localIP, resolvedHost, originalHost)
	case ctx.Bool("tls"):
		return clientTransportTLS(ctx, localIP, resolvedHost, originalHost)
	default:
		return clientTransportDefault(ctx, localIP, resolvedHost, originalHost)
	}
}

// parseHosts will parse the host parameter given.
func parseHosts(h string, resolveDNS bool) []string {
	hosts := strings.Split(h, ",")
	var dst []string
	for _, host := range hosts {
		if !ellipses.HasEllipses(host) {
			if !strings.HasPrefix(host, "file:") {
				dst = append(dst, host)
				continue
			}
			// If host starts with file:, then it is a file containing hosts.
			f, err := os.Open(strings.TrimPrefix(host, "file:"))
			if err != nil {
				fatalIf(probe.NewError(err), "Unable to open host file")
			}
			defer f.Close()
			scanner := bufio.NewScanner(f)
			for scanner.Scan() {
				host := strings.TrimSpace(scanner.Text())
				if len(host) == 0 {
					continue
				}
				if !ellipses.HasEllipses(host) {
					dst = append(dst, host)
					continue
				}
				patterns, perr := ellipses.FindEllipsesPatterns(host)
				if perr != nil {
					fatalIf(probe.NewError(perr), fmt.Sprintf("Unable to parse host parameter: %s", host))
				}
				for _, lbls := range patterns.Expand() {
					dst = append(dst, strings.Join(lbls, ""))
				}
			}
			if err := scanner.Err(); err != nil {
				fatalIf(probe.NewError(err), "Unable to read host file")
			}
			continue
		}
		patterns, perr := ellipses.FindEllipsesPatterns(host)
		if perr != nil {
			fatalIf(probe.NewError(perr), "Unable to parse host parameter")
		}
		for _, lbls := range patterns.Expand() {
			dst = append(dst, strings.Join(lbls, ""))
		}
	}

	if !resolveDNS {
		return dst
	}

	var resolved []string
	for _, hostport := range dst {
		host, port, _ := net.SplitHostPort(hostport)
		if host == "" {
			host = hostport
		}
		ips, err := net.LookupIP(host)
		if err != nil {
			fatalIf(probe.NewError(err), "Could not get IPs for "+hostport)
		}
		for _, ip := range ips {
			if port == "" {
				resolved = append(resolved, ip.String())
			} else {
				// net.JoinHostPort adds the brackets IPv6 needs ("[::1]:9000").
				resolved = append(resolved, net.JoinHostPort(ip.String(), port))
			}
		}
	}
	return resolved
}

// parseHostPairs parses the host string into hostPair slices. When resolveDNS is true,
// each hostname is resolved to its IPs and each IP becomes a separate pair carrying the
// original hostname so that S3 signing and SNI remain correct.
func parseHostPairs(h string, resolveDNS bool) []hostPair {
	raw := parseHosts(h, false)
	if !resolveDNS {
		pairs := make([]hostPair, len(raw))
		for i, r := range raw {
			pairs[i] = hostPair{resolved: r}
		}
		return pairs
	}
	var pairs []hostPair
	for _, hostport := range raw {
		host, port, _ := net.SplitHostPort(hostport)
		if host == "" {
			host = hostport
		}
		// IPs are resolved once at startup and pinned for the duration of the
		// benchmark run. TTL-based refresh is intentionally not supported.
		ips, err := net.LookupIP(host)
		if err != nil {
			fatalIf(probe.NewError(err), "Could not get IPs for "+hostport)
		}
		for _, ip := range ips {
			resolved := ip.String()
			if port != "" {
				// Use net.JoinHostPort so IPv6 addresses get correct bracket formatting.
				resolved = net.JoinHostPort(ip.String(), port)
			}
			pairs = append(pairs, hostPair{resolved: resolved, originalHost: hostport})
		}
	}
	return pairs
}

// clientEndpoint returns the endpoint a client is created with.
// With --resolve-host (originalHost set) it is the original hostname, so request
// signing, the Host header and TLS SNI use it while the transport dials the
// resolved IP. RDMA transfers are made by libminiocpp over its own connections,
// which only see the endpoint, not our transport. With --rdma the resolved IP is
// therefore kept as the endpoint, so each client stays pinned to its gateway.
func clientEndpoint(resolved, originalHost string, rdma bool) string {
	if originalHost == "" || rdma {
		return resolved
	}
	return originalHost
}

// warnResolveHostProxy prints a warning when an HTTP(S) proxy from the
// environment applies to the hosts. Proxied connections are not pinned to the
// resolved IPs, so --resolve-host has no effect on how they are spread.
func warnResolveHostProxy(pairs []hostPair, secure bool) {
	if proxy := resolveHostProxy(pairs, secure, http.ProxyFromEnvironment); proxy != "" {
		console.Infoln("Warning: --resolve-host has no effect on connections through proxy " + proxy +
			"; they are not pinned to resolved IPs. Unset HTTP(S)_PROXY or add the host to NO_PROXY.")
	}
}

// resolveHostProxy returns the host of the first proxy that applies to any of
// the original hosts, or "" when none does.
func resolveHostProxy(pairs []hostPair, secure bool, proxyFn func(*http.Request) (*url.URL, error)) string {
	scheme := "http"
	if secure {
		scheme = "https"
	}
	for _, p := range pairs {
		if p.originalHost == "" {
			continue
		}
		req := &http.Request{URL: &url.URL{Scheme: scheme, Host: p.originalHost}}
		if u, err := proxyFn(req); err == nil && u != nil {
			return u.Host
		}
	}
	return ""
}

// mustGetSystemCertPool - return system CAs or empty pool in case of error (or windows)
func mustGetSystemCertPool() *x509.CertPool {
	rootCAs, err := certs.GetRootCAs("")
	if err != nil {
		rootCAs, err = x509.SystemCertPool()
		if err != nil {
			return x509.NewCertPool()
		}
	}
	return rootCAs
}

func newAdminClient(ctx *cli.Context) *madmin.AdminClient {
	pairs := parseHostPairs(ctx.String("host"), ctx.Bool("resolve-host"))
	if len(pairs) == 0 {
		fatalIf(probe.NewError(errors.New("no host defined")), "Unable to create MinIO admin client")
	}

	endpoint := pairs[0].resolved
	if pairs[0].originalHost != "" {
		endpoint = pairs[0].originalHost
	}
	cl, err := madmin.NewWithOptions(endpoint, &madmin.Options{
		Creds:     credentials.NewStaticV4(ctx.String("access-key"), ctx.String("secret-key"), ""),
		Secure:    ctx.Bool("tls") || ctx.Bool("ktls"),
		Transport: clientTransportWithLocalIP(ctx, "", pairs[0].resolved, pairs[0].originalHost),
	})
	fatalIf(probe.NewError(err), "Unable to create MinIO admin client")
	cl.SetAppInfo(appName, pkg.Version)
	return cl
}

func buildCatalogURLs(hosts []string, useTLS bool, externalCatalog iceberg.ExternalCatalogType) []string {
	scheme := "http"
	if useTLS {
		scheme = "https"
	}

	// Determine catalog path based on external catalog type
	catalogPath := "/_iceberg"
	if externalCatalog == iceberg.ExternalCatalogPolaris {
		catalogPath = "/api/catalog"
	}

	urls := make([]string, len(hosts))
	for i, host := range hosts {
		// A bare IPv6 address (from --resolve-host without a port) must be
		// bracketed to form a valid URL.
		if ip := net.ParseIP(host); ip != nil && ip.To4() == nil {
			host = "[" + host + "]"
		}
		urls[i] = scheme + "://" + host + catalogPath
	}
	return urls
}
