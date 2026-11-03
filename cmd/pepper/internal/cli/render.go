package cli

import (
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/olekukonko/tablewriter"
	"github.com/olekukonko/tablewriter/tw"
)

// Output formats accepted by every subcommand that prints data.
const (
	formatTable = "table" // human-readable table (default)
	formatJSON  = "json"  // machine-readable JSON
	formatPlain = "plain" // tab-separated, no borders — for awk/cut/grep
)

// validateFormat normalises --format and rejects unknown values instead of
// silently falling back to a table and confusing whoever is parsing the output.
func validateFormat(cmd, format string) string {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", formatTable:
		return formatTable
	case formatJSON:
		return formatJSON
	case formatPlain:
		return formatPlain
	default:
		fatalf("%s: unknown --format %q (want table, json or plain)", cmd, format)
		return formatTable
	}
}

// renderTable prints a bordered table. Columns listed in rightAlign are
// right-aligned, which is what you want for numbers.
func renderTable(w io.Writer, headers []string, rows [][]string, rightAlign ...int) {
	if len(rows) == 0 {
		_, _ = fmt.Fprintln(w, "No results.")
		return
	}

	opts := []tablewriter.Option{
		// Format options must precede WithHeader: WithHeader runs the header
		// through the formatter immediately, so setting these afterwards is too
		// late. Auto-format title-cases using UAX#29 segmentation, which splits
		// letter→digit runs and turns "P95" into "P 95".
		tablewriter.WithHeaderAutoFormat(tw.Off),
		tablewriter.WithHeaderAutoWrap(tw.WrapNone),
		tablewriter.WithRowAutoWrap(tw.WrapNone),
		tablewriter.WithHeader(headers),
	}
	if len(rightAlign) > 0 {
		per := make([]tw.Align, len(headers))
		for i := range per {
			per[i] = tw.AlignLeft
		}
		for _, c := range rightAlign {
			if c >= 0 && c < len(per) {
				per[c] = tw.AlignRight
			}
		}
		opts = append(opts, tablewriter.WithRowAlignmentConfig(tw.CellAlignment{
			Global:    tw.AlignLeft,
			PerColumn: per,
		}))
	}

	table := tablewriter.NewTable(w, opts...)
	for _, row := range rows {
		if err := table.Append(row); err != nil {
			fatalf("render table: %v", err)
		}
	}
	if err := table.Render(); err != nil {
		fatalf("render table: %v", err)
	}
}

// renderPlain prints tab-separated output so the CLI stays scriptable without
// forcing everyone through JSON. Columns are printed verbatim — no padding — so
// `cut -f2` behaves.
func renderPlain(w io.Writer, headers []string, rows [][]string) {
	if len(headers) > 0 {
		_, _ = fmt.Fprintln(w, strings.Join(headers, "\t"))
	}
	for _, row := range rows {
		_, _ = fmt.Fprintln(w, strings.Join(row, "\t"))
	}
}

// renderRows dispatches between the table and plain formats. JSON is handled by
// the caller, which owns the typed data.
func renderRows(w io.Writer, format string, headers []string, rows [][]string, rightAlign ...int) {
	if format == formatPlain {
		renderPlain(w, headers, rows)
		return
	}
	renderTable(w, headers, rows, rightAlign...)
}

// kv is a field/value pair used by the detail-style commands (status, schema,
// process show). Rendered with the same table styling as list commands so the
// CLI looks like one tool rather than four.
type kv struct {
	Field string
	Value string
}

func renderKV(w io.Writer, format string, title string, pairs []kv) {
	headers := []string{"FIELD", "VALUE"}
	rows := make([][]string, 0, len(pairs))
	for _, p := range pairs {
		rows = append(rows, []string{p.Field, p.Value})
	}

	if format == formatJSON {
		m := make(map[string]string, len(pairs))
		for _, p := range pairs {
			m[p.Field] = p.Value
		}
		encodeJSON(m)
		return
	}

	if title != "" {
		_, _ = fmt.Fprintf(w, "%s\n", title)
	}
	renderRows(w, format, headers, rows)
}

// humanDuration renders a duration the way an operator reads it.
func humanDuration(d time.Duration) string {
	switch {
	case d <= 0:
		return "-"
	case d < time.Millisecond:
		return fmt.Sprintf("%dµs", d.Microseconds())
	case d < time.Second:
		return fmt.Sprintf("%dms", d.Milliseconds())
	case d < time.Minute:
		return fmt.Sprintf("%.2fs", d.Seconds())
	case d < time.Hour:
		return fmt.Sprintf("%dm%ds", int(d.Minutes()), int(d.Seconds())%60)
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh%dm", int(d.Hours()), int(d.Minutes())%60)
	default:
		return fmt.Sprintf("%dd%dh", int(d.Hours())/24, int(d.Hours())%24)
	}
}

// humanAge renders how long ago something happened.
func humanAge(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	d := time.Since(t)
	if d < 0 {
		return "in " + humanDuration(-d)
	}
	return humanDuration(d) + " ago"
}

// fatalf is the single exit path for CLI errors: one line on stderr, exit 1.
func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "pepper: "+format+"\n", args...)
	os.Exit(1)
}

// itoa is a small convenience for building table cells from ints.
func itoa(n int) string { return strconv.Itoa(n) }

// plural picks the right noun form: 1 capability, 2 capabilities.
func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

// formatFloat keeps metric values readable without lying about precision.
func formatFloat(v float64) string {
	if v == math.Trunc(v) && math.Abs(v) < 1e9 {
		return strconv.FormatFloat(v, 'f', -1, 64)
	}
	return strconv.FormatFloat(v, 'f', 2, 64)
}
