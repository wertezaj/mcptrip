// Package mcp holds MCP-level logic on top of JSON-RPC.
package mcp

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
)

type ToolsSnapshot struct {
	SHA256     string
	Names      []string
	NextCursor string
}

// HashToolsList hashes only the "tools" array, canonicalized: keys sorted, no
// whitespace or HTML escaping, number literals as sent, tools sorted by name.
// Each pagination page is hashed on its own.
func HashToolsList(result json.RawMessage) (ToolsSnapshot, error) {
	var r struct {
		Tools      []json.RawMessage `json:"tools"`
		NextCursor string            `json:"nextCursor"`
	}
	if err := json.Unmarshal(result, &r); err != nil {
		return ToolsSnapshot{}, fmt.Errorf("mcp: tools/list result: %w", err)
	}
	if r.Tools == nil {
		return ToolsSnapshot{}, errors.New("mcp: tools/list result has no tools array")
	}

	type entry struct {
		name  string
		canon []byte
	}
	entries := make([]entry, 0, len(r.Tools))
	for i, raw := range r.Tools {
		canon, name, err := canonicalTool(raw)
		if err != nil {
			return ToolsSnapshot{}, fmt.Errorf("mcp: tools[%d]: %w", i, err)
		}
		entries = append(entries, entry{name: name, canon: canon})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].name != entries[j].name {
			return entries[i].name < entries[j].name
		}
		return bytes.Compare(entries[i].canon, entries[j].canon) < 0
	})

	// hash.Hash.Write never returns an error, so its results are not checked.
	h := sha256.New()
	names := make([]string, len(entries))
	h.Write([]byte{'['})
	for i, e := range entries {
		if i > 0 {
			h.Write([]byte{','})
		}
		h.Write(e.canon)
		names[i] = e.name
	}
	h.Write([]byte{']'})
	return ToolsSnapshot{
		SHA256:     hex.EncodeToString(h.Sum(nil)),
		Names:      names,
		NextCursor: r.NextCursor,
	}, nil
}

func canonicalTool(raw json.RawMessage) (canon []byte, name string, err error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, "", err
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, "", errors.New("tool is not an object")
	}
	name, ok = obj["name"].(string)
	if !ok {
		return nil, "", errors.New("tool has no string name")
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, "", err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}), name, nil
}
