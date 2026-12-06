package marketplace_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

// maxColumns is what a GitHub code block shows without scrolling.
const maxColumns = 100

// Everything a reader of the example sees as code (SQL, configuration, Go, and the code blocks of
// the documents) fits a GitHub code block. Generated files are exempt.
func TestCodeFitsAGitHubCodeBlock(t *testing.T) {
	t.Parallel()
	seen := 0
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		ext := filepath.Ext(path)
		switch {
		case err != nil || d.IsDir() || strings.HasSuffix(path, "_gen.go"):
			return err
		case ext != ".go" && ext != ".sql" && ext != ".yaml" && ext != ".md":
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		seen++
		for _, l := range tooWide(string(src), ext == ".md") {
			t.Errorf("%s:%d: wider than %d columns", path, l, maxColumns)
		}
		return nil
	})
	if err != nil || seen == 0 {
		t.Fatalf("walked %d files: %v", seen, err)
	}
}

// tooWide lists the lines (1-based) wider than maxColumns, a tab counting as four; in markdown only
// the lines of fenced code blocks count (prose is wrapped by the reader). A fence of backticks or
// tildes closes at a line of at least as many of the same, and nothing else.
func tooWide(src string, markdown bool) []int {
	var wide []int
	fence := "" // the run that opened the block the line is in
	for i, line := range strings.Split(src, "\n") {
		if markdown {
			text := strings.TrimSpace(line)
			switch {
			case fence == "":
				fence = openingFence(text)
				continue
			case strings.HasPrefix(text, fence) && strings.Trim(text, fence[:1]) == "":
				fence = ""
				continue
			}
		}
		if utf8.RuneCountInString(line)+3*strings.Count(line, "\t") > maxColumns {
			wide = append(wide, i+1)
		}
	}
	return wide
}

// openingFence returns the run of backticks or tildes that makes text open a code block, or "".
func openingFence(text string) string {
	for _, mark := range []string{"`", "~"} {
		if n := len(text) - len(strings.TrimLeft(text, mark)); n >= 3 {
			return text[:n]
		}
	}
	return ""
}

func TestTooWide(t *testing.T) {
	t.Parallel()
	fits, long := strings.Repeat("x", maxColumns), strings.Repeat("x", maxColumns+1)
	for name, tc := range map[string]struct {
		src      string
		markdown bool
		want     []int
	}{
		"at the limit":      {src: fits},
		"over it":           {src: "a\n" + long, want: []int{2}},
		"a tab counts four": {src: "\t" + fits[3:], want: []int{1}},
		"runes, not bytes":  {src: strings.Repeat("é", maxColumns)},
		"markdown prose":    {src: long, markdown: true},
		"markdown code block": {src: long + "\n```go\n" + long + "\n```\n" + long, markdown: true,
			want: []int{3}},
		"a shorter fence inside": {src: "````\n```\n" + long + "\n````\n" + long, markdown: true,
			want: []int{3}},
		"tildes": {src: "~~~ sql\n```\n" + long + "\n~~~\n" + long, markdown: true,
			want: []int{3}},
	} {
		if got := tooWide(tc.src, tc.markdown); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

// Migrations are declarative: tables, constraints, indexes, generated columns, policies and
// privileges, and nothing that stores code in the database. Business rules are statements of the
// modules' own sqlgen configurations (ARCHITECTURE.md, "What the database guarantees").
func TestMigrationsStoreNoCode(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("internal/*/migrations/*.sql")
	if err != nil || len(files) < 7 {
		t.Fatalf("found %d migrations: %v", len(files), err)
	}
	for _, path := range files {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if found := storedCode(string(src)); found != "" {
			t.Errorf("%s: %q stores code in the database: write the rule as a statement of the "+
				"module", path, found)
		}
	}
}

// storedCode returns the first statement of src (comments and string literals left out) that
// creates a function, procedure, aggregate, trigger, rule, or that runs an anonymous block or names
// a procedural language; "" when there is none.
func storedCode(src string) string {
	return storedCodePattern.FindString(stripCommentsAndStrings(src))
}

var storedCodePattern = regexp.MustCompile(`(?i)\bcreate\s+(or\s+replace\s+)?` +
	`(constraint\s+trigger|event\s+trigger|trigger|function|procedure|aggregate|rule)\b` +
	`|\bdo\s+(language\s+\w+\s+)?\$|\blanguage\s+\w+`)

// stripCommentsAndStrings blanks the comments (-- to the end of the line, nested /* */) and the
// contents of single-quoted strings, quote doubling included, so that words in them are not read
// as SQL.
func stripCommentsAndStrings(src string) string {
	var out strings.Builder
	for i := 0; i < len(src); {
		switch {
		case strings.HasPrefix(src[i:], "--"):
			for i < len(src) && src[i] != '\n' {
				i++
			}
		case strings.HasPrefix(src[i:], "/*"):
			for depth := 0; i < len(src); {
				switch {
				case strings.HasPrefix(src[i:], "/*"):
					depth++
					i += 2
				case strings.HasPrefix(src[i:], "*/"):
					depth--
					i += 2
				default:
					i++
				}
				if depth == 0 {
					break
				}
			}
			out.WriteByte(' ')
		case src[i] == '\'':
			out.WriteString("''")
			for i++; i < len(src); i++ {
				if src[i] == '\'' {
					if i+1 < len(src) && src[i+1] == '\'' {
						i++
						continue
					}
					break
				}
			}
			i++
		default:
			out.WriteByte(src[i])
			i++
		}
	}
	return out.String()
}

func TestStoredCode(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, src string
		want      bool
	}{
		{"a function", "CREATE FUNCTION f() RETURNS int AS 'select 1' LANGUAGE sql", true},
		{"or replace", "create or replace\n  function f() returns int", true},
		{"a procedure", "CREATE PROCEDURE p() AS $$ $$", true},
		{"a trigger", "CREATE TRIGGER t BEFORE UPDATE ON x EXECUTE FUNCTION f()", true},
		{"a constraint trigger", "CREATE CONSTRAINT  TRIGGER t AFTER INSERT ON x", true},
		{"an event trigger", "CREATE EVENT TRIGGER t ON ddl_command_end", true},
		{"a rule", "CREATE RULE r AS ON UPDATE TO x DO INSTEAD NOTHING", true},
		{"an aggregate", "CREATE AGGREGATE a(int) (sfunc = f, stype = int)", true},
		{"an anonymous block", "DO $$ BEGIN END $$", true},
		{"a language", "ALTER FUNCTION f() LANGUAGE plpgsql", true},
		{"after a string", "SELECT 'x'; CREATE TRIGGER t", true},
		{"a table", "CREATE TABLE trigger_log (function text, rule text)", false},
		{"a policy", "CREATE POLICY p ON t USING (current_setting('x', true) > '')", false},
		{"a line comment", "-- CREATE FUNCTION f()\nSELECT 1", false},
		{"a block comment", "/* a /* nested */ CREATE TRIGGER */ SELECT 1", false},
		{"a string", "SELECT 'CREATE FUNCTION it''s' || ' LANGUAGE sql'", false},
		{"a comment in a string", "SELECT '-- CREATE TRIGGER'", false},
		{"a string in a comment", "-- it's CREATE TRIGGER\nSELECT 1", false},
	} {
		if got := storedCode(tc.src); (got != "") != tc.want {
			t.Errorf("%s: storedCode(%q) = %q, want found = %v", tc.name, tc.src, got, tc.want)
		}
	}
}
