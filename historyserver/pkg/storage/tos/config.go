package tos

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type config struct {
	Bucket        string
	Endpoint      string
	Region        string
	AccessKey     string
	SecretKey     string
	SecurityToken string
}

func storageEnv(name string) string {
	if value := os.Getenv("RAY_HISTORY_" + name); value != "" {
		return value
	}
	return os.Getenv(name)
}

// Backend JSON overrides the supplied fields; other fields retain their environment values.
// Credentials are read only from the environment so config files can be shared safely.
func loadConfig(data map[string]any) (*config, error) {
	c := &config{
		Bucket: storageEnv("TOS_BUCKET"), Endpoint: storageEnv("TOS_ENDPOINT"), Region: storageEnv("TOS_REGION"),
		AccessKey: storageEnv("TOS_ACCESS_KEY"), SecretKey: storageEnv("TOS_SECRET_KEY"), SecurityToken: storageEnv("TOS_SECURITY_TOKEN"),
	}
	fields := []struct {
		key   string
		env   string
		value *string
	}{
		{"tosBucket", "TOS_BUCKET", &c.Bucket},
		{"tosRegion", "TOS_REGION", &c.Region},
		{"tosEndpoint", "TOS_ENDPOINT", &c.Endpoint},
	}
	for _, field := range fields {
		if value, ok := data[field.key]; ok {
			text, ok := value.(string)
			if !ok {
				return nil, fmt.Errorf("TOS config field %s must be a string", field.key)
			}
			*field.value = text
		}
		*field.value = strings.TrimSpace(*field.value)
		if *field.value == "" {
			return nil, fmt.Errorf("TOS requires RAY_HISTORY_%s, %s, or config field %s", field.env, field.env, field.key)
		}
	}
	if c.AccessKey == "" || c.SecretKey == "" {
		return nil, fmt.Errorf("TOS requires RAY_HISTORY_TOS_ACCESS_KEY or TOS_ACCESS_KEY, and RAY_HISTORY_TOS_SECRET_KEY or TOS_SECRET_KEY")
	}
	if !strings.Contains(c.Endpoint, "://") {
		c.Endpoint = "https://" + c.Endpoint
	}
	endpoint, err := url.Parse(c.Endpoint)
	if err != nil || (endpoint.Scheme != "https" && endpoint.Scheme != "http") || endpoint.Hostname() == "" ||
		endpoint.User != nil || (endpoint.Path != "" && endpoint.Path != "/") || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return nil, fmt.Errorf("TOS endpoint must be an HTTP(S) host without credentials, path, query, or fragment")
	}
	if port := endpoint.Port(); port != "" || strings.HasSuffix(endpoint.Host, ":") {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, fmt.Errorf("TOS endpoint port must be between 1 and 65535")
		}
	}
	c.Endpoint = endpoint.Scheme + "://" + endpoint.Host
	return c, nil
}
