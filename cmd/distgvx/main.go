// Command distgvx is the coordinator, the node agent and the CLI in one binary.
package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/gfire-sigs/distgvx/internal/agent"
	"github.com/gfire-sigs/distgvx/internal/api"
	"github.com/gfire-sigs/distgvx/internal/client"
	"github.com/gfire-sigs/distgvx/internal/coord"
)

const version = "0.2.0"

// maxStdinBytes bounds the input that `run -i` captures. It stays below the
// coordinator request limit, and a bigger input belongs in a shared file.
const maxStdinBytes = 1 << 20

// globals are the flags shared by every subcommand.
type globals struct {
	coordinator string
	token       string
	tokenFile   string
	caFile      string
}

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 {
		usage()
		return 2
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "serve":
		return cmdServe(rest)
	case "node":
		return cmdNode(rest)
	case "run":
		return cmdRun(rest)
	case "ps":
		return cmdPs(rest)
	case "kill":
		return cmdKill(rest)
	case "logs":
		return cmdLogs(rest)
	case "nodes":
		return cmdNodes(rest)
	case "cluster":
		return cmdCluster(rest)
	case "inspect":
		return cmdInspect(rest)
	case "version":
		fmt.Println("distgvx", version)
		return 0
	case "help", "-h", "--help":
		usage()
		return 0
	default:
		fmt.Fprintf(os.Stderr, "distgvx: unknown command %q\n", cmd)
		usage()
		return 2
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `distgvx - process-level distribution with one filesystem view

  serve      run the coordinator (process table, PID allocation, placement)
  node       run a node agent (one gvx sandbox: one container)
  run        start a process in the cluster and stream its output
  ps         list the cluster process table
  kill       send a signal to a cluster PID
  logs       print or follow the output of a cluster PID
  nodes      list nodes
  cluster    show the shared filesystem paths
  inspect    print one process as JSON

Common flags: -coordinator URL, -token TOKEN, -token-file FILE, -ca-file FILE
"serve" has its own flags; see serve -h.
`)
}

func (g *globals) add(fs *flag.FlagSet) {
	fs.StringVar(&g.coordinator, "coordinator", envOr("DISTGVX_COORDINATOR", "http://127.0.0.1:7777"), "coordinator URL")
	fs.StringVar(&g.token, "token", os.Getenv("DISTGVX_TOKEN"), "cluster token")
	fs.StringVar(&g.tokenFile, "token-file", "", "file with the cluster token")
	fs.StringVar(&g.caFile, "ca-file", os.Getenv("DISTGVX_CA_FILE"), "PEM file with the CA of an https coordinator (default: the system roots)")
}

// tlsConfig returns nil when the system roots are to be used.
func (g *globals) tlsConfig() (*tls.Config, error) {
	if g.caFile == "" {
		return nil, nil
	}
	pem, err := os.ReadFile(g.caFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s has no certificate", g.caFile)
	}
	return &tls.Config{RootCAs: roots}, nil
}

func (g *globals) client() (*client.Client, error) {
	token, err := readTokenFlag(g.token, g.tokenFile)
	if err != nil {
		return nil, err
	}
	conf, err := g.tlsConfig()
	if err != nil {
		return nil, err
	}
	return client.New(g.coordinator, token, conf), nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func readTokenFlag(token, tokenFile string) (string, error) {
	if tokenFile != "" {
		raw, err := os.ReadFile(tokenFile)
		if err != nil {
			// A deployment may pass the token through the environment instead of
			// a file; only fail when neither is available.
			if token != "" {
				return token, nil
			}
			return "", err
		}
		return strings.TrimSpace(string(raw)), nil
	}
	return token, nil
}

// serve runs the coordinator.
func cmdServe(args []string) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	var g globals
	listen := fs.String("listen", "127.0.0.1:7777", "listen address")
	tokenFileOut := fs.String("token-file-out", "", "write the token to this file; without -token, a token that is already in the file is used again")
	printToken := fs.Bool("print-token", false, "print the token on start")
	fs.StringVar(&g.token, "token", os.Getenv("DISTGVX_TOKEN"), "cluster token (empty: generate one)")
	pidFile := fs.String("pid-file", "", "keep the cluster PID counter in this file, so a restart does not repeat PIDs")
	certFile := fs.String("tls-cert", "", "PEM certificate; serve https (needs -tls-key)")
	keyFile := fs.String("tls-key", "", "PEM key of -tls-cert")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if (*certFile == "") != (*keyFile == "") {
		fmt.Fprintln(os.Stderr, "distgvx serve: -tls-cert and -tls-key go together")
		return 2
	}
	token, err := serveToken(g.token, *tokenFileOut)
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx serve:", err)
		return 1
	}
	if g.token == "" && *tokenFileOut == "" && !*printToken {
		fmt.Fprintln(os.Stderr, "distgvx serve: generated a token that nobody can see; use -print-token or -token-file-out")
	}
	if *printToken {
		fmt.Println(token)
	}
	st := coord.New(token)
	if *pidFile != "" {
		if err := st.PersistPIDs(*pidFile); err != nil {
			fmt.Fprintln(os.Stderr, "distgvx serve:", err)
			return 1
		}
	}
	go func() {
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for range t.C {
			st.Reap()
		}
	}()
	scheme := "http"
	if *certFile != "" {
		scheme = "https"
	}
	coordinator := scheme + "://" + *listen
	if host, _, err := net.SplitHostPort(*listen); err == nil && scheme == "http" && !isLoopback(host) {
		fmt.Fprintln(os.Stderr, "distgvx serve: warning: the token crosses the network in plain text; use -tls-cert and -tls-key, or a trusted network such as WireGuard")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	srv := &http.Server{
		Addr:              *listen,
		Handler:           coord.Handler(st, coordinator),
		ReadHeaderTimeout: 10 * time.Second,
		// Long polls end at shutdown, so it does not have to wait for them.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	shutdown := make(chan struct{})
	go func() {
		defer close(shutdown)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	fmt.Fprintf(os.Stderr, "distgvx coordinator listening on %s\n", coordinator)
	serve := srv.ListenAndServe
	if scheme == "https" {
		serve = func() error { return srv.ListenAndServeTLS(*certFile, *keyFile) }
	}
	if err := serve(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	<-shutdown // ListenAndServe returns before the open requests are done
	return 0
}

func isLoopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}

// serveToken returns the cluster token: the given one, else the one already in
// file, else a new one. It leaves the token in file when file is set. Reading
// the file first keeps the token over a restart, so the nodes stay valid.
func serveToken(token, file string) (string, error) {
	if token == "" && file != "" {
		raw, err := os.ReadFile(file)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		token = strings.TrimSpace(string(raw))
		if token != "" {
			return token, nil
		}
	}
	if token == "" {
		buf := make([]byte, 24)
		if _, err := rand.Read(buf); err != nil {
			return "", err
		}
		token = hex.EncodeToString(buf)
	}
	if file != "" {
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			return "", err
		}
		if err := os.WriteFile(file, []byte(token+"\n"), 0o600); err != nil {
			return "", err
		}
	}
	return token, nil
}

// node runs the node agent.
func cmdNode(args []string) int {
	fs := flag.NewFlagSet("node", flag.ContinueOnError)
	var g globals
	g.add(fs)
	name := fs.String("name", "", "node name (default: hostname)")
	container := fs.String("container", api.DefaultContainer, "container name; one sandbox per container, several per machine")
	runtimeName := fs.String("runtime", "gvx", "process runtime: gvx (sandbox) or host (no isolation, dev only)")
	backend := fs.String("backend", "auto", "gvx backend: auto (on Linux kvm then systrap; on macOS hvf), kvm, systrap, hvf, whpx")
	image := fs.String("image", "alpine:3.20", "OCI image for the node sandbox")
	workdir := fs.String("workdir", "", "default working directory inside the sandbox")
	stateDir := fs.String("state-dir", "/var/tmp/distgvx", "local state directory (control token, layer cache)")
	maxProcs := fs.Int("max-procs", 64, "maximum processes running at once on this node")
	defaultShares := fs.Bool("default-shares", true, "share existing /nix (ro), /home (rw) and /workspace (rw)")
	metaDir := fs.String("meta-dir", "", "writable host directory for gvx hostfs metadata of read-write shares")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	var shares []api.Share
	if *defaultShares {
		if fi, err := os.Stat("/nix"); err == nil && fi.IsDir() {
			shares = append(shares, api.Share{Path: "/nix", Mode: "ro"})
		}
		for _, path := range []string{"/home", "/workspace"} {
			if writableDir(path) {
				shares = append(shares, api.Share{Path: path, Mode: "rw"})
			}
		}
	}
	for _, spec := range fs.Args() {
		sh, err := parseShare(spec)
		if err != nil {
			fmt.Fprintf(os.Stderr, "distgvx node: %v\n", err)
			return 2
		}
		// An explicit share replaces a default one for the same path.
		shares = slices.DeleteFunc(shares, func(old api.Share) bool { return old.Path == sh.Path })
		shares = append(shares, sh)
	}
	token, err := readTokenFlag(g.token, g.tokenFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "distgvx node: %v\n", err)
		return 1
	}
	conf, err := g.tlsConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "distgvx node: %v\n", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	cfg := agent.Config{
		TLS:         conf,
		Coordinator: g.coordinator,
		Token:       token,
		Name:        *name,
		Container:   *container,
		Runtime:     *runtimeName,
		MaxProcs:    *maxProcs,
		Sandbox: agent.SandboxConfig{
			Image:    *image,
			Backend:  *backend,
			Shares:   shares,
			WorkDir:  *workdir,
			StateDir: *stateDir,
			MetaDir:  *metaDir,
		},
	}
	if err := agent.Run(ctx, cfg); err != nil {
		if errors.Is(err, context.Canceled) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "distgvx node: %v\n", err)
		return 1
	}
	return 0
}

// writableDir reports whether the agent user can create files in dir. A
// read-write bind mount needs that for the gvx hostfs metadata lock.
func writableDir(dir string) bool {
	fi, err := os.Stat(dir)
	if err != nil || !fi.IsDir() {
		return false
	}
	f, err := os.CreateTemp(dir, ".distgvx-probe-*")
	if err != nil {
		return false
	}
	name := f.Name()
	_ = f.Close()
	_ = os.Remove(name)
	return true
}

func parseShare(spec string) (api.Share, error) {
	parts := strings.SplitN(spec, ":", 2)
	mode := "rw"
	path := parts[0]
	if len(parts) == 2 {
		mode = parts[1]
	}
	if mode != "ro" && mode != "rw" {
		return api.Share{}, fmt.Errorf("share %q: mode must be ro or rw", spec)
	}
	if !strings.HasPrefix(path, "/") {
		return api.Share{}, fmt.Errorf("share %q: path must be absolute", spec)
	}
	return api.Share{Path: filepath.Clean(path), Mode: mode}, nil
}

type repeated []string

func (r *repeated) String() string     { return strings.Join(*r, ",") }
func (r *repeated) Set(v string) error { *r = append(*r, v); return nil }

// run starts a process and follows its output.
func cmdRun(args []string) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	var g globals
	g.add(fs)
	node := fs.String("node", "", "place on this node (or node/container)")
	container := fs.String("container", "", "place in a container with this name")
	dir := fs.String("dir", "", "working directory in the guest")
	user := fs.String("user", "", "guest user")
	stdin := fs.Bool("i", false, "send this command's stdin to the process (up to 1 MiB)")
	detach := fs.Bool("detach", false, "print the cluster PID and return")
	var envv repeated
	fs.Var(&envv, "env", "KEY=VALUE (repeatable)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	argv := fs.Args()
	if len(argv) > 0 && argv[0] == "--" {
		argv = argv[1:]
	}
	if len(argv) == 0 {
		fmt.Fprintln(os.Stderr, "distgvx run: need a command, for example: distgvx run -- /bin/echo hello")
		return 2
	}
	c, err := g.client()
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx run:", err)
		return 1
	}
	var input []byte
	if *stdin {
		input, err = io.ReadAll(io.LimitReader(os.Stdin, maxStdinBytes+1))
		if err != nil {
			fmt.Fprintln(os.Stderr, "distgvx run: read stdin:", err)
			return 1
		}
		if len(input) > maxStdinBytes {
			fmt.Fprintf(os.Stderr, "distgvx run: stdin is larger than %d bytes; put it in a shared file instead\n", maxStdinBytes)
			return 2
		}
	}
	ctx := context.Background()
	p, err := c.Start(ctx, api.StartRequest{
		Argv:      argv,
		Env:       envv,
		Dir:       *dir,
		User:      *user,
		Node:      *node,
		Container: *container,
		Stdin:     input,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx run:", err)
		return 1
	}
	if *detach {
		fmt.Printf("%d\n", p.PID)
		return 0
	}
	fmt.Fprintf(os.Stderr, "distgvx: pid %d on %s/%s\n", p.PID, p.Node, p.Container)

	// Pass the first interrupt on to the process and keep reading, so its last
	// output and its exit status are not lost. A second one ends this client.
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		name := "SIGINT"
		if <-sigs == syscall.SIGTERM {
			name = "SIGTERM"
		}
		signal.Reset(syscall.SIGINT, syscall.SIGTERM)
		if err := c.Signal(ctx, p.PID, name); err != nil {
			fmt.Fprintln(os.Stderr, "distgvx run:", err)
		}
	}()

	page, err := c.Follow(ctx, p.PID, printRecords)
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx run:", err)
		return 1
	}
	return exitStatus(page)
}

// exitStatus is the exit status of run: the one of the process, as a shell
// reports it.
func exitStatus(page api.LogPage) int {
	if page.Error != "" {
		fmt.Fprintln(os.Stderr, "distgvx run:", page.Error)
		return max(page.ExitCode, 1)
	}
	if page.Signal != 0 {
		return 128 + int(page.Signal)
	}
	return page.ExitCode
}

func printRecords(recs []api.LogRecord) {
	for _, r := range recs {
		switch r.Stream {
		case api.StreamStderr:
			os.Stderr.Write(r.Data)
		case api.StreamSystem: // a note of distgvx, not output
			fmt.Fprintf(os.Stderr, "distgvx: %s", r.Data)
		default:
			os.Stdout.Write(r.Data)
		}
	}
}

func cmdPs(args []string) int {
	fs := flag.NewFlagSet("ps", flag.ContinueOnError)
	var g globals
	g.add(fs)
	jsonOut := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	c, err := g.client()
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx ps:", err)
		return 1
	}
	procs, err := c.Processes(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx ps:", err)
		return 1
	}
	if *jsonOut {
		raw, _ := json.MarshalIndent(procs, "", "  ")
		fmt.Println(string(raw))
		return 0
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "GPID\tNODE\tCONTAINER\tNODE-PID\tSTATE\tEXIT\tELAPSED\tCOMMAND")
	for _, p := range procs {
		elapsed := time.Since(p.StartedAt)
		if p.EndedAt != nil {
			elapsed = p.EndedAt.Sub(p.StartedAt)
		}
		fmt.Fprintf(w, "%d\t%s\t%s\t%d\t%s\t%s\t%s\t%s\n",
			p.PID, p.Node, p.Container, p.GuestPID, p.State, exitText(p), elapsed.Truncate(time.Millisecond), strings.Join(p.Argv, " "))
	}
	w.Flush()
	return 0
}

func exitText(p api.Process) string {
	switch {
	case p.Error != "":
		return "error"
	case p.Signal != 0:
		return fmt.Sprintf("signal %d", p.Signal)
	case p.State == api.StateExited || p.State == api.StateFailed:
		return strconv.Itoa(p.ExitCode)
	}
	return "-"
}

func cmdKill(args []string) int {
	fs := flag.NewFlagSet("kill", flag.ContinueOnError)
	var g globals
	g.add(fs)
	sig := fs.String("signal", "SIGTERM", "signal name or number")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() == 0 {
		fmt.Fprintln(os.Stderr, "distgvx kill: need at least one cluster PID")
		return 2
	}
	c, err := g.client()
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx kill:", err)
		return 1
	}
	code := 0
	for _, raw := range fs.Args() {
		pid, err := strconv.ParseInt(raw, 10, 32)
		if err != nil {
			fmt.Fprintf(os.Stderr, "distgvx kill: bad pid %q\n", raw)
			code = 1
			continue
		}
		if err := c.Signal(context.Background(), int32(pid), *sig); err != nil {
			fmt.Fprintf(os.Stderr, "distgvx kill: pid %d: %v\n", pid, err)
			code = 1
		}
	}
	return code
}

func cmdLogs(args []string) int {
	fs := flag.NewFlagSet("logs", flag.ContinueOnError)
	var g globals
	g.add(fs)
	follow := fs.Bool("f", false, "follow until the process ends")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "distgvx logs: need one cluster PID")
		return 2
	}
	pid, err := strconv.ParseInt(fs.Arg(0), 10, 32)
	if err != nil {
		fmt.Fprintf(os.Stderr, "distgvx logs: bad pid %q\n", fs.Arg(0))
		return 2
	}
	c, err := g.client()
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx logs:", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if *follow {
		_, err = c.Follow(ctx, int32(pid), printRecords)
	} else {
		var page api.LogPage
		page, err = c.Logs(ctx, int32(pid), 0, false)
		printRecords(page.Records)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "distgvx logs:", err)
		return 1
	}
	return 0
}

func cmdNodes(args []string) int {
	fs := flag.NewFlagSet("nodes", flag.ContinueOnError)
	var g globals
	g.add(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	c, err := g.client()
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx nodes:", err)
		return 1
	}
	info, err := c.Cluster(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx nodes:", err)
		return 1
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NAME\tCONTAINER\tHEALTH\tBACKEND\tRUNNING\tTOTAL\tSANDBOX\tIMAGE")
	for _, n := range info.Nodes {
		health := "down"
		if n.Healthy {
			health = "up"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%d\t%s\t%s\n", n.Name, n.Container, health, n.Backend, n.Running, n.Total, n.SandboxID, n.Image)
	}
	w.Flush()
	return 0
}

func cmdCluster(args []string) int {
	fs := flag.NewFlagSet("cluster", flag.ContinueOnError)
	var g globals
	g.add(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	c, err := g.client()
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx cluster:", err)
		return 1
	}
	info, err := c.Cluster(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx cluster:", err)
		return 1
	}
	fmt.Printf("coordinator  %s\n", info.Coordinator)
	fmt.Printf("api version  %d\n", info.APIVersion)
	fmt.Printf("up since     %s\n", info.StartedAt.Format(time.RFC3339))
	fmt.Printf("nodes        %d\n", len(info.Nodes))
	fmt.Println("shared paths (identical on every node and inside every sandbox):")
	for _, sh := range info.Shares {
		fmt.Printf("  %-16s %s\n", sh.Path, sh.Mode)
	}
	return 0
}

func cmdInspect(args []string) int {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	var g globals
	g.add(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "distgvx inspect: need one cluster PID")
		return 2
	}
	pid, err := strconv.ParseInt(fs.Arg(0), 10, 32)
	if err != nil {
		fmt.Fprintf(os.Stderr, "distgvx inspect: bad pid %q\n", fs.Arg(0))
		return 2
	}
	c, err := g.client()
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx inspect:", err)
		return 1
	}
	p, err := c.Process(context.Background(), int32(pid))
	if err != nil {
		fmt.Fprintln(os.Stderr, "distgvx inspect:", err)
		return 1
	}
	raw, _ := json.MarshalIndent(p, "", "  ")
	fmt.Println(string(raw))
	return 0
}
