package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"strings"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	volunteerv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/volunteer/v1"
)

func env(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func parseDSNs(value string) []string {
	var dsns []string
	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			dsns = append(dsns, part)
		}
	}
	return dsns
}

func main() {
	dsns := parseDSNs(os.Getenv("DB_SHARDS"))
	store, err := NewStore(dsns)
	if err != nil {
		log.Fatalf("connect database: %v", err)
	}
	defer func() { _ = store.Close() }()

	cache := NewCache(env("REDIS_ADDR", "redis:6379"))
	defer func() { _ = cache.Close() }()
	if err := cache.Ping(context.Background()); err != nil {
		log.Printf("redis ping: %v", err)
	}

	service := NewService(store, cache)

	grpcPort := env("GRPC_PORT", "50051")
	listener, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		log.Fatalf("listen grpc: %v", err)
	}

	grpcServer := grpc.NewServer()
	volunteerv1.RegisterVolunteerServiceServer(grpcServer, service)
	reflection.Register(grpcServer)

	go func() {
		log.Printf("grpc listening on :%s", grpcPort)
		if err := grpcServer.Serve(listener); err != nil {
			log.Fatalf("serve grpc: %v", err)
		}
	}()

	mux := runtime.NewServeMux()
	if err := volunteerv1.RegisterVolunteerServiceHandlerServer(context.Background(), mux, service); err != nil {
		log.Fatalf("register gateway: %v", err)
	}

	root := http.NewServeMux()
	root.Handle("/", mux)
	root.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	httpPort := env("HTTP_PORT", "8081")
	log.Printf("http listening on :%s", httpPort)
	if err := http.ListenAndServe(":"+httpPort, root); err != nil {
		log.Fatalf("serve http: %v", err)
	}
}
