package main

import (
	"errors"
	"flag"
	"fmt"
	"gopkg.in/yaml.v3"
	routerui "llm-router/ui"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

func main() {
	configDefault := "config.yaml"
	if executable, err := os.Executable(); err == nil {
		configDefault = filepath.Join(filepath.Dir(executable), "config.yaml")
	}
	if len(os.Args) > 1 && os.Args[1] == "provider" {
		if len(os.Args) < 3 || os.Args[2] != "add" {
			log.Fatal("usage: llm-router provider add [options]")
		}
		if err := addProvider(os.Args[3:], configDefault); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			log.Fatal(err)
		}
		fmt.Println("Provider added. Restart the router to load the configuration.")
		return
	}
	configPath := flag.String("config", configDefault, "configuration file")
	flag.Parse()
	b, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	var cfg Config
	cfg.Routing.Retries = 2
	if err = yaml.Unmarshal(b, &cfg); err != nil {
		log.Fatal(err)
	}
	cfg.defaults()
	for i := range cfg.Providers {
		cfg.Providers[i].APIKey = os.ExpandEnv(cfg.Providers[i].APIKey)
	}
	cfg.Server.APIKey = os.ExpandEnv(cfg.Server.APIKey)
	if err = cfg.validate(); err != nil {
		log.Fatal(err)
	}
	ui, err := routerui.Files.ReadFile("index.html")
	if err != nil {
		log.Fatal(err)
	}
	g := &gateway{cfg: cfg, client: &http.Client{Transport: &http.Transport{Proxy: http.ProxyFromEnvironment, MaxIdleConns: 64, IdleConnTimeout: 90 * time.Second}}, states: map[string]*stats{}, sticky: map[string]stickyItem{}, logs: make([]record, 100), ui: ui}
	if err := g.initPricing(*configPath); err != nil {
		log.Fatal(err)
	}
	go g.probeLoop()
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/models", g.models)
	mux.HandleFunc("/v1/chat/completions", g.proxy)
	mux.HandleFunc("/v1/responses", g.proxy)
	mux.HandleFunc("/v1/messages", g.proxy)
	mux.HandleFunc("/api/status", g.status)
	mux.HandleFunc("POST /api/strategy", g.setStrategy)
	mux.HandleFunc("POST /api/pricing/import", g.importPricing)
	mux.HandleFunc("/api/logs", g.getLogs)
	mux.HandleFunc("GET /api/benchmark", func(w http.ResponseWriter, r *http.Request) {
		if g.authorized(w, r) {
			http.ServeFileFS(w, r, routerui.Files, "benchmark.json")
		}
	})
	mux.HandleFunc("/api/events", func(w http.ResponseWriter, r *http.Request) {
		if g.authorized(w, r) {
			g.events.ServeHTTP(w, r)
		}
	})
	mux.HandleFunc("/api/channel/action", g.action)
	mux.HandleFunc("/ui", g.serveUI)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
	log.Printf("LLM router listening on %s", cfg.Server.Listen)
	log.Fatal(http.ListenAndServe(cfg.Server.Listen, mux))
}
