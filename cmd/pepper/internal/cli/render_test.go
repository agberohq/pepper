package cli

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestRenderTablePreservesValues(t *testing.T) {
	var buf bytes.Buffer
	renderTable(&buf, []string{"NAME", "VERSION", "RUNTIME", "GROUPS", "SOURCE"}, [][]string{
		{"text.summarize", "1.0.0", "python", "text,ai", "./caps/text/summarize.py"},
		{"mcp.get_weather", "1.2.3", "http", "external", "http://localhost:3000/mcp"},
	}, 1)

	out := buf.String()
	for _, want := range []string{"text.summarize", "mcp.get_weather", "./caps/text/summarize.py"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lost %q:\n%s", want, out)
		}
	}
	// Row AutoFormat must stay off: capability names are case-sensitive.
	if strings.Contains(out, "Text.Summarize") {
		t.Errorf("values were reformatted:\n%s", out)
	}
	if !strings.Contains(out, "1.0.0") {
		t.Errorf("output lost the version value:\n%s", out)
	}
	t.Logf("\n%s", out)
}

func TestRenderTableEmpty(t *testing.T) {
	var buf bytes.Buffer
	renderTable(&buf, []string{"NAME"}, nil)
	if !strings.Contains(buf.String(), "No results") {
		t.Errorf("empty table = %q, want a friendly message", buf.String())
	}
}

func TestRenderPlainIsTabSeparated(t *testing.T) {
	var buf bytes.Buffer
	renderPlain(&buf, []string{"NAME", "RUNTIME"}, [][]string{{"text.echo", "python"}})
	want := "NAME\tRUNTIME\ntext.echo\tpython\n"
	if buf.String() != want {
		t.Errorf("plain output = %q, want %q", buf.String(), want)
	}
}

func TestRenderKV(t *testing.T) {
	var buf bytes.Buffer
	renderKV(&buf, formatTable, "Pepper Runtime Status", []kv{
		{"workers", "3"}, {"ready", "3"}, {"health", "HEALTHY"},
	})
	out := buf.String()
	if !strings.Contains(out, "Pepper Runtime Status") || !strings.Contains(out, "HEALTHY") {
		t.Errorf("kv output = %q", out)
	}
	t.Logf("\n%s", out)
}

func TestHumanDuration(t *testing.T) {
	cases := map[time.Duration]string{
		0:                       "-",
		500 * time.Microsecond:  "500µs",
		1500 * time.Millisecond: "1.50s",
		2 * time.Minute:         "2m0s",
	}
	for d, want := range cases {
		if got := humanDuration(d); got != want {
			t.Errorf("humanDuration(%v) = %q, want %q", d, got, want)
		}
	}
	if got := humanAge(time.Now().Add(-90 * time.Second)); !strings.HasSuffix(got, "ago") {
		t.Errorf("humanAge = %q, want an 'ago' suffix", got)
	}
}
