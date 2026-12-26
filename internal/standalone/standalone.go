// Package standalone runs the broker and the daemon without a host: the broker behind its own
// secret and self-signed certificate, and a daemon joined to it by a join token that carries the
// broker's URL, the secret and the certificate's fingerprint. Only the daemon reads the token; the
// CLI's other commands talk to the daemon alone.
package standalone

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/awojtas/agentbus/v3/broker"
	"github.com/awojtas/agentbus/v3/client"
	"github.com/awojtas/agentbus/v3/daemon"
	"github.com/awojtas/agentbus/v3/internal/endpoint"
	"github.com/awojtas/agentbus/v3/internal/opencode"
	"github.com/awojtas/agentbus/v3/wire"
)

const (
	// Port is the broker's default port.
	Port = 7300

	joinPrefix = "agentbus1."
	brokerDir  = "broker"
	keysFile   = "keys.pem"
	dbFile     = "broker.db"
	daemonFile = "daemon.json"

	// shutdownWait bounds how long a stopping broker lets requests in flight finish. A held poll
	// would otherwise keep it up for wire.PollWait.
	shutdownWait = 5 * time.Second
)

// IdentityVars are the standalone daemon's identity variables: the harnesses' own, with Codex's
// and OpenCode's first (docs/embedding.md, Daemon).
var IdentityVars = []string{"CODEX_THREAD_ID", "OPENCODE_SESSION_ID", "CLAUDE_CODE_MESSAGING_SOCKET"}

// ErrNotJoined is returned by LoadDaemon when this user hasn't joined a broker.
var ErrNotJoined = errors.New("this workstation hasn't joined a broker: run agentbus setup")

// ErrCertificate is a broker whose certificate isn't the join token's. A daemon passes it on as text.
var ErrCertificate = errors.New("broker's certificate isn't the one in the join token")

// hostPattern is the broker's bound on a host name (broker.hostPattern).
var hostPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)

var hex64 = regexp.MustCompile(`^[0-9a-f]{64}$`)

// Dir is agentbus's configuration directory, made user-only: agentbus in os.UserConfigDir
// (~/.config/agentbus, or %APPDATA%\agentbus on Windows).
func Dir() (string, error) {
	base, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(base, 0o700); err != nil {
		return "", err
	}
	dir := filepath.Join(base, "agentbus")
	if err := endpoint.UserOnlyDir(dir); err != nil {
		return "", err
	}
	return dir, nil
}

// Join is what a daemon needs to reach a broker: its URL, its secret, and the SHA-256 of its
// certificate, which the daemon pins instead of checking the certificate against a CA.
type Join struct {
	URL   string `json:"url"`
	Token string `json:"token"`
	Cert  string `json:"cert"`
}

// String is the join token: joinPrefix, then the JSON in unpadded base64url so it survives a
// shell and a chat window.
func (j Join) String() string {
	b, _ := json.Marshal(j)
	return joinPrefix + base64.RawURLEncoding.EncodeToString(b)
}

// ParseJoin reads a join token, refusing one that doesn't name an https broker by host.
func ParseJoin(s string) (Join, error) {
	var j Join
	rest, ok := strings.CutPrefix(strings.TrimSpace(s), joinPrefix)
	if !ok {
		return j, fmt.Errorf("not an agentbus join token: it should start %q", joinPrefix)
	}
	b, err := base64.RawURLEncoding.DecodeString(rest)
	if err != nil {
		return j, fmt.Errorf("malformed join token: %w", err)
	}
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&j); err != nil {
		return j, fmt.Errorf("malformed join token: %w", err)
	}
	return j, j.check()
}

func (j Join) check() error {
	u, err := url.Parse(j.URL)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("join token's URL %q isn't an https URL to a broker", j.URL)
	}
	if !hex64.MatchString(j.Token) || !hex64.MatchString(j.Cert) {
		return errors.New("malformed join token: its secret or certificate fingerprint is damaged")
	}
	return nil
}

// Client is an HTTP client for a broker whose certificate has SHA-256 fingerprint cert. It checks
// nothing else about the certificate: the pin is the trust, so neither its name nor its expiry
// matters.
func Client(cert string) *http.Client {
	want, _ := hex.DecodeString(cert)
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, // replaced by VerifyConnection's pin
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("broker sent no certificate")
			}
			got := sha256.Sum256(cs.PeerCertificates[0].Raw)
			if subtle.ConstantTimeCompare(got[:], want) != 1 {
				return ErrCertificate
			}
			return nil
		},
	}
	// Longer than wire.SendWait, the broker's longest hold (docs/embedding.md).
	return &http.Client{Transport: tr, Timeout: wire.SendWait + 15*time.Second}
}

// keys is the broker's secret and certificate, kept together in one file so they are written in one
// step.
type keys struct {
	secret string
	cert   tls.Certificate
}

func (k keys) fingerprint() string {
	sum := sha256.Sum256(k.cert.Certificate[0])
	return hex.EncodeToString(sum[:])
}

// brokerKeys reads the broker's keys, making them on first use. It also returns the broker's
// directory.
func brokerKeys() (keys, string, error) {
	base, err := Dir()
	if err != nil {
		return keys{}, "", err
	}
	dir := filepath.Join(base, brokerDir)
	if err := endpoint.UserOnlyDir(dir); err != nil {
		return keys{}, "", err
	}
	path := filepath.Join(dir, keysFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		data, err = createKeys(path)
	}
	if err != nil {
		return keys{}, "", err
	}
	k, err := parseKeys(data)
	if err != nil {
		return keys{}, "", fmt.Errorf("%s: %w", path, err)
	}
	return k, dir, nil
}

// createKeys writes new keys to path unless another process gets there first, in which case it
// returns that process's: a broker starting while `setup` reads its token must not end up with keys the
// token doesn't match. The file is linked into place whole, so neither ever reads half of it.
func createKeys(path string) ([]byte, error) {
	data, err := newKeys()
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return nil, err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	_, err = f.Write(data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	if err := os.Link(tmp, path); errors.Is(err, fs.ErrExist) {
		return os.ReadFile(path)
	} else if err != nil {
		return nil, err
	}
	return data, nil
}

// newKeys makes a secret and a self-signed certificate as PEM blocks. The certificate is pinned
// by fingerprint, so its validity is long and its name is only a label.
func newKeys() ([]byte, error) {
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return nil, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "agentbus broker"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.AddDate(100, 0, 0),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	var out []byte
	for _, b := range []*pem.Block{
		{Type: "AGENTBUS SECRET", Bytes: secret},
		{Type: "CERTIFICATE", Bytes: der},
		{Type: "PRIVATE KEY", Bytes: pkcs8},
	} {
		out = append(out, pem.EncodeToMemory(b)...)
	}
	return out, nil
}

func parseKeys(data []byte) (keys, error) {
	var k keys
	var certPEM, keyPEM []byte
	for {
		var b *pem.Block
		b, data = pem.Decode(data)
		if b == nil {
			break
		}
		switch b.Type {
		case "AGENTBUS SECRET":
			k.secret = hex.EncodeToString(b.Bytes)
		case "CERTIFICATE":
			certPEM = pem.EncodeToMemory(b)
		case "PRIVATE KEY":
			keyPEM = pem.EncodeToMemory(b)
		}
	}
	if !hex64.MatchString(k.secret) {
		return k, errors.New("no secret")
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return k, err
	}
	k.cert = cert
	return k, nil
}

// BrokerJoin is the join token for this user's broker at baseURL, making the broker's keys if
// they don't exist yet.
func BrokerJoin(baseURL string) (Join, error) {
	k, _, err := brokerKeys()
	if err != nil {
		return Join{}, err
	}
	j := Join{URL: strings.TrimRight(baseURL, "/"), Token: k.secret, Cert: k.fingerprint()}
	return j, j.check()
}

// KeptBroker is the broker's folder and which of its database and keys it holds, whether or not a
// broker is set up. It makes neither the folder nor the keys.
func KeptBroker() (dir string, db, keys bool, err error) {
	base, err := Dir()
	if err != nil {
		return "", false, false, err
	}
	dir = filepath.Join(base, brokerDir)
	if db, err = exists(filepath.Join(dir, dbFile)); err != nil {
		return "", false, false, err
	}
	if keys, err = exists(filepath.Join(dir, keysFile)); err != nil {
		return "", false, false, err
	}
	return dir, db, keys, nil
}

func exists(path string) (bool, error) {
	_, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// BackupBroker writes a consistent copy of the standalone broker's database to path, a new file,
// while the broker runs, and returns the copy's path, how many threads it holds, and the path of the
// broker's keys, which the copy leaves out.
func BackupBroker(ctx context.Context, path string) (copied, keysPath string, threads int, err error) {
	if path, err = filepath.Abs(path); err != nil {
		return "", "", 0, err
	}
	store, dir, err := openKept()
	if err != nil {
		return "", "", 0, err
	}
	defer store.Close()
	threads, err = store.Backup(ctx, path)
	return path, filepath.Join(dir, keysFile), threads, err
}

// EndHost ends the sessions of host, a workstation that won't report again, in the standalone
// broker's database, and fails the messages queued for it (broker.Store.EndHost). The broker can be
// running: it reads the database for every answer.
func EndHost(ctx context.Context, host string) (sessions, failed int, err error) {
	store, _, err := openKept()
	if err != nil {
		return 0, 0, err
	}
	defer store.Close()
	return store.EndHost(ctx, host)
}

// openKept opens the standalone broker's database, which must be there already, whether or not the
// broker is running, and returns its folder too.
func openKept() (*broker.Store, string, error) {
	base, err := Dir()
	if err != nil {
		return nil, "", err
	}
	dir := filepath.Join(base, brokerDir)
	db := filepath.Join(dir, dbFile)
	if _, err := os.Stat(db); err != nil {
		return nil, "", fmt.Errorf("no broker database at %s: is this the machine that runs the broker?", db)
	}
	// Open migrates forward as the broker does when it starts; the standalone broker restarts onto
	// an upgraded binary by itself, so a newer CLI doesn't leave it on a schema it doesn't know for long.
	store, err := broker.Open(db)
	return store, dir, err
}

// ServeBroker serves the Broker API on ln over TLS, refusing a request without the broker's secret,
// until ctx ends. Its database and keys are in the broker folder of Dir. It keeps a thread for keep
// after its last message (broker.Store.SetRetention); zero keeps everything.
func ServeBroker(ctx context.Context, ln net.Listener, log *slog.Logger, keep time.Duration) error {
	defer ln.Close()
	k, dir, err := brokerKeys()
	if err != nil {
		return err
	}
	store, err := broker.Open(filepath.Join(dir, dbFile))
	if err != nil {
		return err
	}
	defer store.Close()
	store.SetRetention(keep)
	srv := &http.Server{
		Handler: endpoint.RequireToken(k.secret, broker.NewServer(store).Handler()),
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{k.cert},
		},
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), shutdownWait)
		defer cancel()
		if srv.Shutdown(sctx) != nil {
			srv.Close()
		}
	}()
	log.Info("agentbus broker: listening", "addr", ln.Addr().String(), "dir", dir)
	err = srv.ServeTLS(ln, "", "")
	if errors.Is(err, http.ErrServerClosed) {
		<-stopped
		return nil
	}
	return err
}

// DaemonConfig is what a joined workstation's daemon runs with.
type DaemonConfig struct {
	// Host is the name the broker lists this workstation's sessions under.
	Host string `json:"host"`
	Join
}

// SaveDaemon writes cfg as this user's daemon configuration.
func SaveDaemon(cfg DaemonConfig) error {
	if !hostPattern.MatchString(cfg.Host) {
		return fmt.Errorf("host name %q isn't 1 to 63 letters, digits, '.', '_' or '-'", cfg.Host)
	}
	if err := cfg.Join.check(); err != nil {
		return err
	}
	dir, err := Dir()
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	return endpoint.WriteAtomic(filepath.Join(dir, daemonFile), data)
}

// Leave removes this user's daemon configuration, if there is one.
func Leave() error {
	dir, err := Dir()
	if err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(dir, daemonFile)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// LoadDaemon reads this user's daemon configuration, or returns ErrNotJoined.
func LoadDaemon() (DaemonConfig, error) {
	var cfg DaemonConfig
	dir, err := Dir()
	if err != nil {
		return cfg, err
	}
	path := filepath.Join(dir, daemonFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return cfg, ErrNotJoined
	}
	if err != nil {
		return cfg, err
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return cfg, fmt.Errorf("%s: %w", path, err)
	}
	if err := cfg.Join.check(); err != nil {
		return cfg, fmt.Errorf("%s: %w", path, err)
	}
	if !hostPattern.MatchString(cfg.Host) {
		return cfg, fmt.Errorf("%s: malformed host %q", path, cfg.Host)
	}
	return cfg, nil
}

// Check asks the broker j names for its sessions, to prove the token before it is saved.
func Check(ctx context.Context, j Join) error {
	_, err := client.NewBroker(Client(j.Cert), j.URL, j.Token).Sessions(ctx)
	return err
}

// HostName is this machine's name, if the broker would take it.
func HostName() (string, error) {
	h, err := os.Hostname()
	if err != nil {
		return "", err
	}
	if !hostPattern.MatchString(h) {
		return "", fmt.Errorf("this machine's name %q can't be a host name; pick one with --host", h)
	}
	return h, nil
}

// refreshPlugin rewrites the OpenCode plugin, where one is installed, when it isn't this build's,
// so an upgrade reaches OpenCode without opencode install again. It returns the path it wrote.
func refreshPlugin() (string, error) {
	path, err := opencode.PluginPath()
	if err != nil {
		return "", err
	}
	have, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) || err == nil && bytes.Equal(have, opencode.Plugin) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return opencode.Install()
}

// RunDaemon runs the daemon with this user's configuration until ctx ends.
func RunDaemon(ctx context.Context, log *slog.Logger) error {
	cfg, err := LoadDaemon()
	if err != nil {
		return err
	}
	log.Info("agentbus daemon: starting", "host", cfg.Host, "broker", cfg.URL)
	if path, err := refreshPlugin(); err != nil {
		log.Warn("agentbus daemon: can't update the OpenCode plugin", "err", err)
	} else if path != "" {
		log.Info("agentbus daemon: updated the OpenCode plugin to this build's", "path", path)
	}
	return daemon.Run(ctx, daemon.Config{
		Host:         cfg.Host,
		IdentityVars: IdentityVars,
		Broker:       client.NewBroker(Client(cfg.Cert), cfg.URL, cfg.Token),
		Log:          log,
	})
}
