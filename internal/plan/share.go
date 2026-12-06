package plan

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// A share proof records, per statement, the repeated parameters that sqlgen-verify proved the database types
// alike at every mention, so that the generated code may send each of them once (DOCS.md, section 2.2). The
// configuration names the file (share_proof:); sqlgen-verify -write-share-proof writes it and sqlgen reads it.
// It is a text file, one line per statement that shares a parameter:
//
//	<statement> <fingerprint of its SQL> <parameter>...
//
// An entry applies only to the SQL it was proven for: one whose fingerprint differs from the statement's
// SQL is stale, and the statement then shares nothing.

// ShareEntry is the line of one statement in a share proof.
type ShareEntry struct {
	Statement   string
	Fingerprint string   // Fingerprint of the SQL the parameters were proven for
	Params      []string // the parameters it sends once, without the colon
}

// shareProofHeader starts every share proof.
const shareProofHeader = "# sqlgen share proof, written by sqlgen-verify -write-share-proof: do not edit (DOCS.md, section 2.2).\n" +
	"# <statement> <SQL fingerprint> <parameter>...: the repeated parameters the statement sends once, which the\n" +
	"# verified database types alike at every mention.\n"

// fingerprintLen is the length of a fingerprint: 16 hexadecimal digits.
const fingerprintLen = 16

// Fingerprint identifies the SQL of a statement as the configuration writes it: the first 64 bits of its
// SHA-256, in hexadecimal.
func Fingerprint(sql string) string {
	sum := sha256.Sum256([]byte(sql))
	return hex.EncodeToString(sum[:fingerprintLen/2])
}

// FormatShareProof writes the share proof of entries, in their order; an entry without parameters is left
// out.
func FormatShareProof(entries []ShareEntry) []byte {
	var b bytes.Buffer
	b.WriteString(shareProofHeader)
	for _, e := range entries {
		if len(e.Params) == 0 {
			continue
		}
		fmt.Fprintf(&b, "%s %s %s\n", e.Statement, e.Fingerprint, strings.Join(e.Params, " "))
	}
	return b.Bytes()
}

// ParseShareProof reads a share proof (FormatShareProof); blank lines and lines starting with # are skipped.
// An error names the line.
func ParseShareProof(data []byte) (map[string]ShareEntry, error) {
	out := map[string]ShareEntry{}
	sc := bufio.NewScanner(bytes.NewReader(data))
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Fields(line)
		if len(f) < 3 {
			return nil, fmt.Errorf("line %d: want <statement> <fingerprint> <parameter>..., got %q", n, line)
		}
		e := ShareEntry{Statement: f[0], Fingerprint: f[1], Params: f[2:]}
		if _, err := hex.DecodeString(e.Fingerprint); err != nil || len(e.Fingerprint) != fingerprintLen || strings.ToLower(e.Fingerprint) != e.Fingerprint {
			return nil, fmt.Errorf("line %d: %q is not a fingerprint (%d lower-case hexadecimal digits)", n, e.Fingerprint, fingerprintLen)
		}
		if _, dup := out[e.Statement]; dup {
			return nil, fmt.Errorf("line %d: statement %s is listed twice", n, e.Statement)
		}
		seen := map[string]bool{}
		for _, p := range e.Params {
			if seen[p] {
				return nil, fmt.Errorf("line %d: statement %s lists parameter %s twice", n, e.Statement, p)
			}
			seen[p] = true
		}
		out[e.Statement] = e
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
