package main

import (
	"errors"
	"flag"
	"fmt"
	"gopkg.in/yaml.v3"
	"llm-router/internal/fingerprint"
	"math"
	"net/url"
	"os"
	"regexp"
	"strings"
)

// The lock spans read-modify-rename across both CLI additions and live pricing imports.
func lockConfig(path string) (func(), error) {
	name := path + ".lock"
	f, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, fmt.Errorf("acquire configuration lock: %w", err)
	}
	f.Close()
	return func() { os.Remove(name) }, nil
}

func addProvider(args []string, defaultPath string) error {
	flags := flag.NewFlagSet("provider add", flag.ContinueOnError)
	path := flags.String("config", defaultPath, "gateway configuration file")
	name := flags.String("name", "", "unique channel name")
	base := flags.String("base-url", "", "upstream HTTP(S) API base URL")
	protocol := flags.String("protocol", "openai", "openai or anthropic")
	key := flags.String("key-env", "", "environment variable containing the API key")
	priority := flags.Int("priority", 0, "routing priority")
	multiplier := flags.Float64("price-multiplier", 1, "multiple of official model prices")
	models := map[string]string{}
	flags.Func("model", "model ID or logical=upstream mapping (repeatable)", func(value string) error {
		logical, upstream, mapped := strings.Cut(value, "=")
		if !mapped {
			upstream = logical
		}
		if logical == "" || upstream == "" {
			return errors.New("model names must be nonempty")
		}
		if _, ok := models[logical]; ok {
			return fmt.Errorf("duplicate model %q", logical)
		}
		models[logical] = upstream
		return nil
	})
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	u, err := url.Parse(*base)
	if err != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("-base-url requires an HTTP(S) API base URL")
	}
	if *multiplier < 0 || math.IsNaN(*multiplier) || math.IsInf(*multiplier, 0) {
		return errors.New("-price-multiplier must be finite and nonnegative")
	}
	item := map[string]any{"name": *name, "protocol": *protocol, "base_url": *base, "models": models, "priority": *priority, "price_multiplier": *multiplier}
	if *key != "" {
		if !regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`).MatchString(*key) {
			return errors.New("-key-env requires an environment variable name")
		}
		item["api_key"] = "${" + *key + "}"
	}
	unlock, err := lockConfig(*path)
	if err != nil {
		return err
	}
	defer unlock()
	data, err := os.ReadFile(*path)
	if err != nil {
		return err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return err
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return errors.New("expected config YAML mapping")
	}
	root := doc.Content[0]
	var providers *yaml.Node
	for i := 0; i < len(root.Content); i += 2 {
		if root.Content[i].Value == "providers" {
			providers = root.Content[i+1]
			break
		}
	}
	if providers == nil {
		providers = &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
		root.Content = append(root.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "providers"}, providers)
	}
	if providers.Kind != yaml.SequenceNode {
		return errors.New("providers must be a list")
	}
	var node yaml.Node
	if err := node.Encode(item); err != nil {
		return err
	}
	providers.Content = append(providers.Content, &node)
	var cfg Config
	cfg.Fingerprint = fingerprint.Defaults()
	if err := root.Decode(&cfg); err != nil {
		return err
	}
	cfg.defaults()
	if err := cfg.validate(); err != nil {
		return err
	}
	out, err := yaml.Marshal(&doc)
	if err != nil {
		return err
	}
	return atomicConfigWrite(*path, out)
}
