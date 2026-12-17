package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/protobuf/types/descriptorpb"
)

const version = "0.1.0"

type stringList []string

func (s *stringList) String() string {
	return strings.Join(*s, ",")
}

func (s *stringList) Set(value string) error {
	*s = append(*s, value)
	return nil
}

type config struct {
	target             string
	protosets          stringList
	reflect            bool
	reflectTimeout     time.Duration
	insecure           bool
	caCert             string
	clientCert         string
	clientKey          string
	serverName         string
	authority          string
	userAgent          string
	maxFrameBytes      int
	maxMessageBytes    int
	maxConcurrentCalls int
	emitUnpopulated    bool
	useProtoNames      bool
	showVersion        bool
}

func main() {
	logger := log.New(os.Stderr, "grpc-sidecar: ", log.LstdFlags|log.Lmicroseconds)
	cfg := parseFlags()

	if cfg.showVersion {
		fmt.Printf("grpc-sidecar %s\n", version)
		return
	}
	if err := run(cfg, logger); err != nil {
		logger.Printf("fatal: %v", err)
		os.Exit(1)
	}
}

func parseFlags() config {
	var cfg config
	flag.StringVar(&cfg.target, "target", "127.0.0.1:50051", "gRPC server target")
	flag.Var(&cfg.protosets, "protoset", "FileDescriptorSet file; repeat for multiple files")
	flag.BoolVar(&cfg.reflect, "reflect", false, "load service descriptors with gRPC server reflection")
	flag.DurationVar(&cfg.reflectTimeout, "reflect-timeout", 15*time.Second, "server reflection timeout")
	flag.BoolVar(&cfg.insecure, "insecure", false, "use plaintext instead of TLS")
	flag.StringVar(&cfg.caCert, "cacert", "", "PEM CA bundle for the server certificate")
	flag.StringVar(&cfg.clientCert, "cert", "", "PEM client certificate for mutual TLS")
	flag.StringVar(&cfg.clientKey, "key", "", "PEM client private key for mutual TLS")
	flag.StringVar(&cfg.serverName, "servername", "", "TLS server name override")
	flag.StringVar(&cfg.authority, "authority", "", "gRPC :authority override")
	flag.StringVar(&cfg.userAgent, "user-agent", "grpc-sidecar/"+version, "gRPC user agent")
	flag.IntVar(&cfg.maxFrameBytes, "max-frame-bytes", 16<<20, "maximum stdin JSON frame size")
	flag.IntVar(&cfg.maxMessageBytes, "max-message-bytes", 16<<20, "maximum gRPC send and receive message size")
	flag.IntVar(&cfg.maxConcurrentCalls, "max-concurrent-calls", 256, "maximum active calls")
	flag.BoolVar(&cfg.emitUnpopulated, "emit-unpopulated", false, "emit unpopulated fields in ProtoJSON")
	flag.BoolVar(&cfg.useProtoNames, "use-proto-names", false, "use proto field names instead of lowerCamelCase")
	flag.BoolVar(&cfg.showVersion, "version", false, "print version and exit")
	flag.Parse()
	return cfg
}

func run(cfg config, logger *log.Logger) error {
	if len(cfg.protosets) == 0 && !cfg.reflect {
		return fmt.Errorf("no descriptors configured; use -protoset or -reflect")
	}
	if cfg.maxFrameBytes <= 0 || cfg.maxMessageBytes <= 0 || cfg.maxConcurrentCalls <= 0 {
		return fmt.Errorf("frame, message, and concurrency limits must be positive")
	}

	dialOptions, err := transportOptions(cfg)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(cfg.target, dialOptions...)
	if err != nil {
		return fmt.Errorf("create gRPC client: %w", err)
	}
	defer conn.Close()

	var files []*descriptorpb.FileDescriptorProto
	for _, path := range cfg.protosets {
		loaded, err := LoadFileDescriptorSet(path)
		if err != nil {
			return err
		}
		files = append(files, loaded...)
		logger.Printf("loaded descriptor set %s (%d files)", path, len(loaded))
	}
	if cfg.reflect {
		ctx, cancel := context.WithTimeout(context.Background(), cfg.reflectTimeout)
		reflected, err := LoadReflectionDescriptors(ctx, reflectionv1.NewServerReflectionClient(conn))
		cancel()
		if err != nil {
			return err
		}
		files = append(files, reflected...)
		logger.Printf("loaded %d files from server reflection", len(reflected))
	}

	registry, err := NewRegistry(files)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	session := NewSession(conn, registry, SessionConfig{
		MaxFrameBytes:      cfg.maxFrameBytes,
		MaxMessageBytes:    cfg.maxMessageBytes,
		MaxConcurrentCalls: cfg.maxConcurrentCalls,
		EmitUnpopulated:    cfg.emitUnpopulated,
		UseProtoNames:      cfg.useProtoNames,
	})
	logger.Printf("ready; target=%s services=%d", cfg.target, len(registry.Services()))
	return session.Run(ctx, os.Stdin, os.Stdout)
}

func transportOptions(cfg config) ([]grpc.DialOption, error) {
	var transportCredentials credentials.TransportCredentials
	if cfg.insecure {
		transportCredentials = insecure.NewCredentials()
	} else {
		tlsConfig := &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: cfg.serverName,
		}
		if cfg.caCert != "" {
			pem, err := os.ReadFile(cfg.caCert)
			if err != nil {
				return nil, fmt.Errorf("read CA certificate: %w", err)
			}
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("CA certificate file %q contains no certificates", cfg.caCert)
			}
			tlsConfig.RootCAs = roots
		}
		if (cfg.clientCert == "") != (cfg.clientKey == "") {
			return nil, fmt.Errorf("-cert and -key must be supplied together")
		}
		if cfg.clientCert != "" {
			certificate, err := tls.LoadX509KeyPair(cfg.clientCert, cfg.clientKey)
			if err != nil {
				return nil, fmt.Errorf("load client key pair: %w", err)
			}
			tlsConfig.Certificates = []tls.Certificate{certificate}
		}
		transportCredentials = credentials.NewTLS(tlsConfig)
	}

	options := []grpc.DialOption{
		grpc.WithTransportCredentials(transportCredentials),
		grpc.WithUserAgent(cfg.userAgent),
	}
	if cfg.authority != "" {
		options = append(options, grpc.WithAuthority(cfg.authority))
	}
	return options, nil
}
