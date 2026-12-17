package mcp

import (
	"encoding/json"
	"strings"
	"testing"
)

const everythingTools = `{"tools":[
 {"name":"get-structured-content","description":"Returns structured content","inputSchema":{"type":"object","properties":{"location":{"type":"string","enum":["New York","Chicago"]}},"required":["location"]},"annotations":{"readOnlyHint":true}},
 {"name":"echo","title":"Echo Tool","description":"Echoes back the input string","inputSchema":{"type":"object","properties":{"message":{"type":"string","description":"Message to echo"}},"required":["message"]},"annotations":{"readOnlyHint":true,"destructiveHint":false}}
],"nextCursor":"page-2","ttlMs":60000}`

// Changing this invalidates every stored hash. Cross-checked with Python's
// json.dumps(sort_keys=True, separators=(",", ":"), ensure_ascii=False).
const goldenHash = "8f83348839b1a89d100440d70c7c79858e031c5e9ce1d2baf9c41f40d8a9a843"

func mustHash(t *testing.T, result string) ToolsSnapshot {
	t.Helper()
	s, err := HashToolsList(json.RawMessage(result))
	if err != nil {
		t.Fatalf("HashToolsList: %v", err)
	}
	return s
}

func TestHashToolsListGolden(t *testing.T) {
	s := mustHash(t, everythingTools)
	if s.SHA256 != goldenHash {
		t.Errorf("sha256 = %s, want %s", s.SHA256, goldenHash)
	}
	if strings.Join(s.Names, ",") != "echo,get-structured-content" {
		t.Errorf("names = %v", s.Names)
	}
	if s.NextCursor != "page-2" {
		t.Errorf("nextCursor = %q", s.NextCursor)
	}
}

func TestHashToolsListIgnoresPresentation(t *testing.T) {
	reordered := `{"ttlMs":1,"tools":[{"annotations":{"destructiveHint":false,"readOnlyHint":true},"inputSchema":{"required":["message"],"properties":{"message":{"description":"Message to echo","type":"string"}},"type":"object"},"description":"Echoes back the input string","title":"Echo Tool","name":"echo"},{"annotations":{"readOnlyHint":true},"inputSchema":{"required":["location"],"type":"object","properties":{"location":{"enum":["New York","Chicago"],"type":"string"}}},"description":"Returns structured content","name":"get-structured-content"}]}`
	if a, b := mustHash(t, everythingTools).SHA256, mustHash(t, reordered).SHA256; a != b {
		t.Fatalf("presentation changed hash: %s vs %s", a, b)
	}
}

func TestHashToolsListDetectsChanges(t *testing.T) {
	base := mustHash(t, everythingTools).SHA256
	changes := map[string]string{
		"description edited":   strings.Replace(everythingTools, "Echoes back", "Echoes", 1),
		"enum value added":     strings.Replace(everythingTools, `"Chicago"]`, `"Chicago","Denver"]`, 1),
		"enum order changed":   strings.Replace(everythingTools, `["New York","Chicago"]`, `["Chicago","New York"]`, 1),
		"annotation flipped":   strings.Replace(everythingTools, `"destructiveHint":false`, `"destructiveHint":true`, 1),
		"number literal form":  strings.Replace(everythingTools, `"annotations":{"readOnlyHint":true}}`, `"annotations":{"readOnlyHint":true},"x":1.0}`, 1),
		"html chars unescaped": strings.Replace(everythingTools, "Echo Tool", "Echo <Tool>", 1),
	}
	for name, changed := range changes {
		if changed == everythingTools {
			t.Fatalf("%s: replacement did not apply", name)
		}
		if got := mustHash(t, changed).SHA256; got == base {
			t.Errorf("%s: hash unchanged", name)
		}
	}
}

func TestHashToolsListEmptyAndErrors(t *testing.T) {
	if s := mustHash(t, `{"tools":[]}`); len(s.Names) != 0 || s.SHA256 == "" {
		t.Errorf("empty list: %+v", s)
	}
	for _, bad := range []string{
		`{}`,
		`{"tools":null}`,
		`{"tools":[1]}`,
		`{"tools":[{"description":"no name"}]}`,
		`{"tools":[{"name":5}]}`,
		`not json`,
	} {
		if _, err := HashToolsList(json.RawMessage(bad)); err == nil {
			t.Errorf("HashToolsList(%s) succeeded, want error", bad)
		}
	}
}
