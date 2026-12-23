package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"sigs.k8s.io/yaml"
)

const (
	minInt32 int64 = -2147483648
	maxInt32 int64 = 2147483647

	// Nearest int64 values representable without rounding in IEEE-754 float64.
	// OpenAPI stores minimum/maximum as float64, so ±math.MaxInt64/MinInt64
	// would round to ±2^63 and overflow int64 conversions during validation.
	minInt64FloatSafe int64 = -9223372036854774784
	maxInt64FloatSafe int64 = 9223372036854774784

	minFloat32 = -3.4e+38
	maxFloat32 = 3.4e+38

	controllerGenQuantityPattern = `^(\+|-)?(([0-9]+(\.[0-9]*)?)|(\.[0-9]+))(([KMGTPE]i)|[numkMGTPE]|([eE](\+|-)?(([0-9]+(\.[0-9]*)?)|(\.[0-9]+))))?$`
	strictQuantityPattern        = `^(\+|-)?(([0-9]+(\.[0-9]*)?)|(\.[0-9]+))(([KMGTPE]i)|[numkMGTPE]|([eE](\+|-)?[0-9]{1,3}))?$`
	rfc3339DateTimePattern       = `^[0-9]{4}-[0-9]{2}-[0-9]{2}T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\.[0-9]+)?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintf(os.Stderr, "usage: %s <crd-bases-dir>\n", os.Args[0])
		os.Exit(1)
	}
	if err := processDir(os.Args[1]); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func processDir(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read dir %s: %w", dir, err)
	}

	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("open root %s: %w", dir, err)
	}
	defer root.Close()

	var files []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if filepath.Ext(entry.Name()) == ".yaml" {
			files = append(files, entry.Name())
		}
	}
	slices.Sort(files)

	for _, name := range files {
		if err := processFile(root, name); err != nil {
			return fmt.Errorf("process %s: %w", filepath.Join(dir, name), err)
		}
	}
	return nil
}

func processFile(root *os.Root, name string) error {
	raw, err := root.ReadFile(name)
	if err != nil {
		return err
	}

	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return err
	}

	if err := processCRD(doc); err != nil {
		return err
	}

	out, err := yaml.Marshal(doc)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	buf.WriteString("---\n")
	buf.Write(out)

	return root.WriteFile(name, buf.Bytes(), 0o600)
}

func processCRD(doc map[string]any) error {
	spec, ok := doc["spec"].(map[string]any)
	if !ok {
		return fmt.Errorf("missing or invalid spec")
	}
	versions, ok := spec["versions"].([]any)
	if !ok {
		return fmt.Errorf("missing or invalid spec.versions")
	}

	for _, rawVer := range versions {
		ver, ok := rawVer.(map[string]any)
		if !ok {
			continue
		}
		schemaContainer, ok := ver["schema"].(map[string]any)
		if !ok {
			continue
		}
		openAPI, ok := schemaContainer["openAPIV3Schema"].(map[string]any)
		if !ok {
			continue
		}
		walkSchema(openAPI)
	}
	return nil
}

func walkSchema(node map[string]any) {
	if node == nil {
		return
	}

	isIntOrString, _ := node["x-kubernetes-int-or-string"].(bool)
	if isIntOrString {
		if pat, hasPattern := node["pattern"].(string); hasPattern {
			if pat == controllerGenQuantityPattern {
				node["pattern"] = strictQuantityPattern
			}
			setDefault(node, "minimum", minInt64FloatSafe)
			setDefault(node, "maximum", maxInt64FloatSafe)
		} else {
			setDefault(node, "minimum", minInt32)
			setDefault(node, "maximum", maxInt32)
		}
		// Do not recurse into anyOf on x-kubernetes-int-or-string nodes:
		// Kubernetes structural schema validation requires anyOf to match
		// [{type: integer}, {type: string}] exactly.
		return
	}

	schemaType, _ := node["type"].(string)
	format, _ := node["format"].(string)

	switch schemaType {
	case "integer":
		switch format {
		case "int32":
			setDefault(node, "minimum", minInt32)
			setDefault(node, "maximum", maxInt32)
		case "int64":
			setDefault(node, "minimum", minInt64FloatSafe)
			setDefault(node, "maximum", maxInt64FloatSafe)
		}
	case "number":
		if format == "" {
			format = "float"
			node["format"] = format
		}
		if format == "float" {
			setDefault(node, "minimum", minFloat32)
			setDefault(node, "maximum", maxFloat32)
		}
	case "string":
		if format == "date-time" {
			setDefault(node, "pattern", rfc3339DateTimePattern)
		}
	}

	if props, ok := node["properties"].(map[string]any); ok {
		for _, v := range props {
			if child, ok := v.(map[string]any); ok {
				walkSchema(child)
			}
		}
	}
	if items, ok := node["items"].(map[string]any); ok {
		walkSchema(items)
	}
	if addProps, ok := node["additionalProperties"].(map[string]any); ok {
		walkSchema(addProps)
	}
	for _, key := range []string{"allOf", "anyOf", "oneOf"} {
		if list, ok := node[key].([]any); ok {
			for _, elem := range list {
				if child, ok := elem.(map[string]any); ok {
					walkSchema(child)
				}
			}
		}
	}
	if notSchema, ok := node["not"].(map[string]any); ok {
		walkSchema(notSchema)
	}
}

func setDefault(node map[string]any, key string, val any) {
	if _, exists := node[key]; !exists {
		node[key] = val
	}
}
