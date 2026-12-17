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
	"fmt"
	"math"
	"os"
	"strings"
	"sync"

	"github.com/minio/cli"
	"github.com/minio/mc/pkg/probe"
	"github.com/minio/minio-go/v7"
	"github.com/minio/pkg/v3/console"
	"github.com/minio/warp/pkg/bench"
	"github.com/minio/warp/pkg/generator"

	"golang.org/x/time/rate"
)

// Collection of warp flags currently supported
var globalFlags = []cli.Flag{
	cli.BoolFlag{
		Name:   "quiet, q",
		Usage:  "disable progress bar display",
		Hidden: true,
	},
	cli.BoolFlag{
		Name:  "no-color",
		Usage: "disable color theme",
	},
	cli.BoolFlag{
		Name:   "json",
		Usage:  "enable JSON formatted output",
		Hidden: true,
	},
	cli.BoolFlag{
		Name:  "debug",
		Usage: "enable debug output",
	},
	cli.BoolFlag{
		Name:  "insecure",
		Usage: "disable TLS certificate verification",
	},
	cli.BoolFlag{
		Name:  "autocompletion",
		Usage: "install auto-completion for your shell",
	},
}

var profileFlags = []cli.Flag{
	cli.StringFlag{
		Name:   "pprofdir",
		Usage:  "Write profiles to this folder",
		Value:  "pprof",
		Hidden: true,
	},

	cli.BoolFlag{
		Name:   "cpu",
		Usage:  "Write a local CPU profile",
		Hidden: true,
	},
	cli.BoolFlag{
		Name:   "mem",
		Usage:  "Write an local allocation profile",
		Hidden: true,
	},
	cli.BoolFlag{
		Name:   "block",
		Usage:  "Write a local goroutine blocking profile",
		Hidden: true,
	},
	cli.BoolFlag{
		Name:   "mutex",
		Usage:  "Write a mutex contention profile",
		Hidden: true,
	},
	cli.BoolFlag{
		Name:   "threads",
		Usage:  "Write a threas create profile",
		Hidden: true,
	},
	cli.BoolFlag{
		Name:   "trace",
		Usage:  "Write an local execution trace",
		Hidden: true,
	},
}

var globalWG sync.WaitGroup

// Set global states. NOTE: It is deliberately kept monolithic to ensure we dont miss out any flags.
func setGlobalsFromContext(ctx *cli.Context) error {
	quiet := ctx.Bool("quiet")
	debug := ctx.Bool("debug")
	json := ctx.Bool("json")
	noColor := ctx.Bool("no-color")
	setGlobals(quiet, debug, json, noColor)
	return nil
}

// Set global states. NOTE: It is deliberately kept monolithic to ensure we dont miss out any flags.
func setGlobals(quiet, debug, json, noColor bool) {
	globalQuiet = globalQuiet || quiet
	globalDebug = globalDebug || debug
	globalJSON = globalJSON || json
	globalNoColor = globalNoColor || noColor

	// Disable colorified messages if requested.
	if globalNoColor || globalQuiet {
		console.SetColorOff()
	}
}

// commandLine attempts to reconstruct the commandline.
func commandLine(ctx *cli.Context) string {
	s := os.Args[0] + " " + ctx.Command.Name
	for _, flag := range ctx.Command.Flags {
		name := strings.Split(flag.GetName(), ",")[0]
		val, err := flagToJSON(ctx, flag, name)
		if err != nil || val == "" {
			continue
		}
		switch name {
		case "access-key", "secret-key", "influxdb", "sts-web-token":
			val = "*REDACTED*"
		}
		s += " --" + flag.GetName() + "=" + val
	}
	return s
}

// Flags common across all I/O commands such as cp, mirror, stat, pipe etc.
var ioFlags = []cli.Flag{
	cli.StringFlag{
		Name:   "host",
		Usage:  "host. Multiple hosts can be specified as a comma separated list.",
		EnvVar: appNameUC + "_HOST",
		Value:  "127.0.0.1:9000",
	},
	cli.StringFlag{
		Name:   "access-key",
		Usage:  "Specify access key",
		EnvVar: appNameUC + "_ACCESS_KEY",
		Value:  "",
	},
	cli.StringFlag{
		Name:   "secret-key",
		Usage:  "Specify secret key",
		EnvVar: appNameUC + "_SECRET_KEY",
		Value:  "",
	},
	cli.StringFlag{
		Name:   "session-token",
		Usage:  "Specify secret key",
		EnvVar: appNameUC + "_SESSION_TOKEN",
		Value:  "",
	},
	cli.BoolFlag{
		Name:   "tls",
		Usage:  "Use TLS (HTTPS) for transport",
		EnvVar: appNameUC + "_TLS",
	},
	cli.BoolFlag{
		Name:   "ktls",
		Usage:  "Use Kernel TLS (HTTPS) for transport if available",
		EnvVar: appNameUC + "_KTLS",
	},
	cli.StringFlag{
		Name:   "rdma",
		Usage:  "Use S3-over-RDMA dispatch for PUT/GET. Values: \"cpu\" (host memory) or \"gpu\" (GPU-Direct). Requires an RDMA build of warp. Empty disables RDMA.",
		EnvVar: appNameUC + "_RDMA",
		Value:  "",
	},
	cli.StringFlag{
		Name:   "rdma.window",
		Usage:  "Stage RDMA PUTs through a pinned window of this size instead of pinning the whole object, e.g. \"64MiB\". Objects upload as multipart, so the ETag gains a -N suffix. Empty pins the whole object.",
		EnvVar: appNameUC + "_RDMA_WINDOW",
		Value:  "",
	},
	cli.StringFlag{
		Name:   "region",
		Usage:  "Specify a custom region",
		EnvVar: appNameUC + "_REGION",
	},
	cli.StringFlag{
		Name:   "sts-web-token",
		Usage:  "Specify the STS web token (prefix with file: to load from a file)",
		EnvVar: appNameUC + "_STS_WEB_TOKEN",
	},
	cli.StringFlag{
		Name:   "signature",
		Usage:  "Specify a signature method. Available values are S3V2, S3V4, IAM, STS_WEB_TOKEN",
		Value:  "S3V4",
		Hidden: true,
	},
	cli.BoolFlag{
		Name:  "encrypt",
		Usage: "encrypt/decrypt objects (using server-side encryption with random keys)",
	},
	cli.BoolFlag{
		Name:  "sse-s3-encrypt",
		Usage: "server-side sse-s3 encrypt/decrypt objects",
	},
	cli.StringFlag{
		Name:  "bucket",
		Value: appName + "-benchmark-bucket",
		Usage: "Bucket to use for benchmark data. ALL DATA WILL BE DELETED IN BUCKET!",
	},
	cli.StringFlag{
		Name:  "host-select",
		Value: string(hostSelectTypeWeighed),
		Usage: fmt.Sprintf("Host selection algorithm. Can be %q or %q", hostSelectTypeWeighed, hostSelectTypeRoundrobin),
	},
	cli.BoolFlag{
		Name:   "resolve-host",
		Usage:  "Resolve the host(s) ip(s) (including multiple A/AAAA records). S3 requests keep the hostname for TLS and signing. Iceberg catalog requests still connect by IP, so their TLS certificate checks can fail",
		Hidden: true,
	},
	cli.IntFlag{
		Name:  "concurrent",
		Value: 20,
		Usage: "Run this many concurrent operations per warp client",
	},
	cli.IntFlag{
		Name:   "sndbuf",
		Value:  32 * 1024, // 32KiB up from 4KiB default
		Usage:  "specify custom write socket buffer size in bytes",
		Hidden: true,
	},
	cli.IntFlag{
		Name:   "rcvbuf",
		Value:  32 * 1024, // 32KiB up from 4KiB default
		Usage:  "specify custom read socket buffer size in bytes",
		Hidden: true,
	},
	cli.BoolFlag{
		Name:  "noprefix",
		Usage: "Do not use separate prefix for each thread",
	},
	cli.StringFlag{
		Name:  "prefix",
		Usage: "Use a custom prefix for each thread",
	},
	cli.BoolFlag{
		Name:  "disable-multipart",
		Usage: "disable multipart uploads",
	},
	cli.BoolFlag{
		Name:  "disable-sha256-payload",
		Usage: "disable calculating sha256 on client side for uploads",
	},
	cli.BoolFlag{
		Name:  "md5",
		Usage: "Add MD5 sum to uploads",
	},
	cli.StringFlag{
		Name:  "storage-class",
		Value: "",
		Usage: "Specify custom storage class, for instance 'STANDARD' or 'REDUCED_REDUNDANCY'.",
	},
	cli.BoolFlag{
		Name:   "disable-http-keepalive",
		Usage:  "Disable HTTP Keep-Alive",
		Hidden: true,
	},
	cli.BoolFlag{
		Name:   "http2",
		Usage:  "enable HTTP2 support if server supports it",
		Hidden: true,
	},
	cli.BoolFlag{
		Name:  "stress",
		Usage: "stress test only and discard output",
	},
	cli.StringFlag{
		Name:   "influxdb",
		EnvVar: appNameUC + "_INFLUXDB_CONNECT",
		Usage:  "Send operations to InfluxDB. Specify as 'http://<token>@<hostname>:<port>/<bucket>/<org>'",
	},
	cli.Float64Flag{
		Name:  "rps-limit",
		Value: 0,
		Usage: "Rate limit each instance to this number of requests per second (0 to disable)",
	},
	cli.BoolFlag{
		Name:   "stdout",
		Usage:  "Send operations to stdout",
		Hidden: true,
	},
	cli.StringFlag{
		Name:  "lookup",
		Usage: "Force requests to be 'host' for host-style or 'path' for path-style lookup. Default will attempt autodetect based on remote host name.",
	},
	cli.StringFlag{
		Name:  "checksum",
		Usage: "Add checksum to uploaded object. Values: CRC64NVME, CRC32[-FO], CRC32C[-FO], SHA1, SHA256, MD5, MD5CS, SHA512, XXH64, XXH3 or XXH128. Requires server trailing headers (AWS, MinIO)",
		Value: "",
	},
}

func getCommon(ctx *cli.Context, src func() generator.Source) bench.Common {
	var extra []chan<- bench.Operation
	u, err := parseInfluxURL(ctx)
	if err != nil {
		fatalIf(probe.NewError(err), "invalid influx config")
	}
	if u != nil {
		if in := newInfluxDB(ctx, &globalWG); in != nil {
			extra = append(extra, in)
		}
	}
	statusln := func(s string) {
		console.Eraseline()
		console.Print(s)
	}
	if globalQuiet {
		statusln = func(_ string) {}
	}

	if ctx.Bool("stdout") {
		globalQuiet = true
		statusln = func(_ string) {}
		so := make(chan bench.Operation, 1000)
		go func() {
			i := 0
			var errState bool
			for op := range so {
				if errState {
					continue
				}
				errState = op.WriteCSV(os.Stdout, i) != nil
				i++
			}
		}()
		extra = append(extra, so)
	}
	noOps := ctx.Bool("stress")

	rdmaMode := ctx.String("rdma")
	var rdmaWindow int64
	if w := ctx.String("rdma.window"); w != "" {
		sz, err := toSize(w)
		if err != nil {
			console.Fatalf("error parsing --rdma.window: %v\n", err)
		}
		// toSize returns uint64; anything past MaxInt64 would wrap negative,
		// and a negative window reads as "not set" -- silently ignoring what
		// was asked for rather than rejecting it.
		if sz > math.MaxInt64 {
			console.Fatalf("--rdma.window %s is too large\n", w)
		}
		rdmaWindow = int64(sz)
	}
	switch rdmaMode {
	case bench.RDMAModeOff:
	case bench.RDMAModeCPU:
		if !bench.HasRDMA {
			fatalIf(errDummy(), "--rdma=cpu requires the RDMA build of warp (built with -tags=rdma against libminiocpp)")
		}
	case bench.RDMAModeGPU:
		if !bench.HasRDMA {
			fatalIf(errDummy(), "--rdma=gpu requires the RDMA build of warp (built with -tags=rdma against libminiocpp)")
		}
		if !bench.HasRDMAGPU() {
			fatalIf(errDummy(), "--rdma=gpu is unavailable: %s", bench.RDMAGPUUnavailable())
		}
	default:
		fatalIf(errDummy(), `--rdma must be "cpu", "gpu", or empty (got %q)`, rdmaMode)
	}
	// Only GET and PUT allocate a registered buffer and hand it to minio-go's
	// RDMA dispatch. Any other benchmark would run entirely over HTTP and
	// report the result as if RDMA had been used.
	if rdmaMode != bench.RDMAModeOff {
		switch ctx.Command.Name {
		case "get", "put":
		default:
			fatalIf(errDummy(), "--rdma is only supported by the get and put benchmarks (got %q)", ctx.Command.Name)
		}
	}
	if rdmaMode != bench.RDMAModeOff && !minio.IsRDMAAvailable() {
		console.Infoln("Warning: RDMA requested but no S3 over RDMA connection was detected; transfers may fail or fall back")
	}

	rpsLimit := ctx.Float64("rps-limit")
	var rpsLimiter *rate.Limiter
	if rpsLimit > 0 {
		// Allow for concurrent bursts.
		rpsLimiter = rate.NewLimiter(rate.Limit(rpsLimit), ctx.Int("concurrent"))
	}
	// Create put options now, so ensure that trailing headers are set.
	putOpts := putOpts(ctx)
	clients := newClientPool(ctx)
	return bench.Common{
		Client:          clients.Next,
		ClientEndpoint:  clients.Endpoint,
		ClientTransport: clients.Transport,
		Concurrency:     ctx.Int("concurrent"),
		Source:          src,
		Bucket:          ctx.String("bucket"),
		Location:        ctx.String("region"),
		PutOpts:         putOpts,
		RDMAMode:        rdmaMode,
		RDMAWindow:      rdmaWindow,
		ObjSize:         objSize(ctx),
		DiscardOutput:   noOps,
		ExtraOut:        extra,
		RpsLimiter:      rpsLimiter,
		Transport:       clientTransport(ctx),
		UpdateStatus:    statusln,
		TotalClients:    1, // Default to 1 for single-client mode
	}
}
