package runtime

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// Implementations must be safe for concurrent use.
type LogSink interface {
	// level: 0=debug, 1=info, 2=warn, 3=error.
	Log(level uint32, msg string)
}

const (
	envModuleName       = "env"
	redactedPlaceholder = "[REDACTED]"
)

var awsKeyPattern = regexp.MustCompile(`AKIA[0-9A-Z]{16}`)

var ssrfHostPatterns = []string{
	"169.254.169.254",          // AWS / GCP / Azure IMDS
	"metadata.google.internal", // GCP metadata DNS name
	"100.100.100.200",          // Alibaba Cloud metadata
}

// URL hosts are CIDR-matched so all of RFC-1918, loopback and link-local is covered.
var privateCIDRs = func() []*net.IPNet {
	specs := []string{
		"10.0.0.0/8",
		"172.16.0.0/12",
		"192.168.0.0/16",
		"127.0.0.0/8",
		"169.254.0.0/16", // link-local
	}
	out := make([]*net.IPNet, 0, len(specs))
	for _, spec := range specs {
		_, network, err := net.ParseCIDR(spec)
		if err != nil {
			panic("hostimports: bad CIDR " + spec + ": " + err.Error())
		}
		out = append(out, network)
	}
	return out
}()

var urlTokenPattern = regexp.MustCompile(`https?://[^\s]+`)

func hostInURL(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return parsed.Hostname()
}

func outOfGuestMemory(mem api.Memory, ptr, length uint32) bool {
	return uint64(ptr)+uint64(length) > uint64(mem.Size())
}

type redactingLogSink struct {
	inner LogSink
}

func newRedactingLogSink(inner LogSink) LogSink {
	return &redactingLogSink{inner: inner}
}

// NewRedactingLogSink scrubs AWS access keys, cloud metadata hosts and
// private-network URLs; it is the filter applied to all guest host_log output.
func NewRedactingLogSink(inner LogSink) LogSink {
	return newRedactingLogSink(inner)
}

const (
	maxHostLogBytes    = 16 << 10
	maxHostRandomBytes = 4 << 10
)

func (r *redactingLogSink) Log(level uint32, msg string) {
	if r == nil || r.inner == nil {
		return
	}
	cleaned := awsKeyPattern.ReplaceAllString(msg, redactedPlaceholder)
	cleaned = redactSSRFHosts(cleaned)
	cleaned = redactPrivateURLs(cleaned)
	r.inner.Log(level, cleaned)
}

func redactSSRFHosts(msg string) string {
	for _, pattern := range ssrfHostPatterns {
		lowerPattern := strings.ToLower(pattern)
		for {
			match := strings.Index(strings.ToLower(msg), lowerPattern)
			if match < 0 {
				break
			}
			start := match
			for start > 0 && !isLogSeparator(msg[start-1]) {
				start--
			}
			end := match + len(pattern)
			for end < len(msg) && !isLogSeparator(msg[end]) {
				end++
			}
			msg = msg[:start] + redactedPlaceholder + msg[end:]
		}
	}
	return msg
}

func redactPrivateURLs(msg string) string {
	return urlTokenPattern.ReplaceAllStringFunc(msg, func(token string) string {
		host := hostInURL(token)
		if host == "" {
			return token
		}
		ip := net.ParseIP(host)
		if ip == nil {
			return token
		}
		for _, network := range privateCIDRs {
			if network.Contains(ip) {
				return redactedPlaceholder
			}
		}
		return token
	})
}

func isLogSeparator(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

func defaultClock() int64 {
	return time.Now().UnixNano()
}

func fillRandomBytes(buf []byte) error {
	_, err := rand.Read(buf)
	return err
}

// Exists so tests can inject build failures via withHostBuilder.
type hostBuilder interface {
	build(ctx context.Context, rt wazero.Runtime, logSink LogSink, clock func() int64) (wazero.CompiledModule, error)
}

// Registers exactly three functions: no WASI, network, filesystem or exec.
// randFill defaults to crypto/rand.
func buildHostModule(ctx context.Context, rt wazero.Runtime, logSink LogSink, clock func() int64, randFill ...func([]byte) error) (wazero.CompiledModule, error) {
	fillFn := fillRandomBytes
	if len(randFill) > 0 && randFill[0] != nil {
		fillFn = randFill[0]
	}

	redacting := newRedactingLogSink(logSink)

	hostMod := rt.NewHostModuleBuilder(envModuleName)

	hostMod = hostMod.NewFunctionBuilder().
		WithGoModuleFunction(
			api.GoModuleFunc(func(ctx context.Context, mod api.Module, stack []uint64) {
				level := uint32(api.DecodeU32(stack[0]))
				msgPtr := api.DecodeU32(stack[1])
				msgLen := api.DecodeU32(stack[2])

				mem := mod.Memory()
				if mem == nil {
					return
				}
				if msgLen > maxHostLogBytes {
					msgLen = maxHostLogBytes
				}
				if outOfGuestMemory(mem, msgPtr, msgLen) {
					return
				}
				msg, _ := mem.Read(msgPtr, msgLen)
				redacting.Log(level, string(msg))
			}),
			[]api.ValueType{api.ValueTypeI32, api.ValueTypeI32, api.ValueTypeI32},
			[]api.ValueType{},
		).
		Export("host_log")

	hostMod = hostMod.NewFunctionBuilder().
		WithGoModuleFunction(
			api.GoModuleFunc(func(ctx context.Context, mod api.Module, stack []uint64) {
				stack[0] = api.EncodeI64(clock())
			}),
			[]api.ValueType{},
			[]api.ValueType{api.ValueTypeI64},
		).
		Export("host_now_unix_nanos")

	hostMod = hostMod.NewFunctionBuilder().
		WithGoModuleFunction(
			api.GoModuleFunc(func(ctx context.Context, mod api.Module, stack []uint64) {
				bufPtr := api.DecodeU32(stack[0])
				bufLen := api.DecodeU32(stack[1])

				mem := mod.Memory()
				if mem == nil || bufLen == 0 || bufLen > maxHostRandomBytes {
					return
				}
				// Bounded by guest memory so a guest cannot make the host allocate up to 4 GiB.
				if outOfGuestMemory(mem, bufPtr, bufLen) {
					return
				}
				buf := make([]byte, bufLen)
				if err := fillFn(buf); err != nil {
					// Zero-fill on error so the guest never sees stale bytes.
					for i := range buf {
						buf[i] = 0
					}
				}
				mem.Write(bufPtr, buf)
			}),
			[]api.ValueType{api.ValueTypeI32, api.ValueTypeI32},
			[]api.ValueType{},
		).
		Export("host_random_bytes")

	compiled, err := hostMod.Compile(ctx)
	if err != nil {
		return nil, fmt.Errorf("runtime: build host module: %w", err)
	}
	return compiled, nil
}

func instantiateHostModule(ctx context.Context, rt wazero.Runtime, logSink LogSink, clock func() int64, r *Runtime) error {
	var compiled wazero.CompiledModule
	var err error

	if r != nil && r.hostBuild != nil {
		compiled, err = r.hostBuild.build(ctx, rt, logSink, clock)
	} else if r != nil && r.randFill != nil {
		compiled, err = buildHostModule(ctx, rt, logSink, clock, r.randFill)
	} else {
		compiled, err = buildHostModule(ctx, rt, logSink, clock)
	}
	if err != nil {
		return err
	}
	_, err = rt.InstantiateModule(ctx, compiled, wazero.NewModuleConfig().WithName(envModuleName))
	if err != nil {
		return fmt.Errorf("runtime: instantiate host module: %w", err)
	}
	return nil
}
