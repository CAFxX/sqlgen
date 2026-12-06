package sqlgen

// Repeated parameters on the $N dialects (DOCS.md, section 2.2). A parameter that a statement mentions more
// than once as a value can be sent once, every mention reading the same $N, only when the database gives
// every mention the same type: one $N has one type, so a value compared with a real and a double precision
// column, or with a timestamp and a timestamptz one, silently becomes another value at one of them, and text
// against jsonb or bigint fails. Casts in the SQL do not help. Whether the types agree is a property of the
// schema, which the generator does not see, so sqlgen-verify proves it against the verified database and
// records the proven parameters in the share proof the configuration names (internal/plan, share.go); the
// generator shares exactly those (Slot.Param) and the runtime only numbers the placeholders. A statement
// whose SQL changed since its proof shares nothing until it is proven again.

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"

	"github.com/CAFxX/sqlgen/internal/plan"
	"github.com/CAFxX/sqlgen/runtime/rt"
)

// shareProofPath returns the share proof file cfg names (share_proof:), resolved against the directory of
// the configuration file it was parsed from (the working directory for a Config built in Go); "" when it
// names none.
func shareProofPath(cfg Config) string {
	if cfg.ShareProof == "" || filepath.IsAbs(cfg.ShareProof) || cfg.src == nil || cfg.src.file == "" {
		return cfg.ShareProof
	}
	return filepath.Join(filepath.Dir(cfg.src.file), cfg.ShareProof)
}

// loadShareProof reads the share proof cfg names: nil when it names none, empty when the file does not exist
// (nothing is proven yet).
func loadShareProof(cfg Config, dialect rt.Dialect) (map[string]plan.ShareEntry, error) {
	if cfg.ShareProof == "" {
		return nil, nil
	}
	if dialect != rt.DialectDollar {
		return nil, at(fmt.Errorf("sqlgen: share_proof applies to the postgres and cockroachdb dialects only: dialect %s sends one argument per placeholder", cfg.Dialect), "share_proof")
	}
	path := shareProofPath(cfg)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]plan.ShareEntry{}, nil
	}
	if err != nil {
		return nil, at(fmt.Errorf("sqlgen: read share proof: %w", err), "share_proof")
	}
	proof, err := plan.ParseShareProof(data)
	if err != nil {
		return nil, at(fmt.Errorf("sqlgen: share proof %s: %w", path, err), "share_proof")
	}
	return proof, nil
}

// repeatedParams lists, in the order of their first mention, the parameters (indexes in cs.Params) whose
// mentions could share one $N: on the $N dialect, mentioned at least twice as a value (in the statement or
// its optional blocks; a composed query has parameters of its own), and never forwarded from another
// pipeline operation (Arg[T]: a forwarded value is read from the server, not bound).
func repeatedParams(cs *compiledStmt) []int {
	if !cs.Dollar {
		return nil
	}
	var order []int
	mentions := map[int]int{}
	var walk func(blk *parsedBlock)
	walk = func(blk *parsedBlock) {
		for _, sl := range blk.Slots {
			switch sl.Kind {
			case rt.SlotScalar:
				if mentions[sl.ParamIdx] == 0 {
					order = append(order, sl.ParamIdx)
				}
				mentions[sl.ParamIdx]++
			case rt.SlotOptBlock:
				walk(sl.Inner)
			}
		}
	}
	walk(&cs.Root)
	var out []int
	for _, p := range order {
		if mentions[p] > 1 && !cs.Params[p].IsArg {
			out = append(out, p)
		}
	}
	return out
}

// applyShareProof shares the parameters entry (the statement's line of the share proof; ok false: none)
// proves for cs, whose SQL is sql: numbered from 1 in the order of their first mention, the first
// math.MaxUint8 of them (rt.Slot.Param). An entry made from other SQL is stale and shares nothing.
func applyShareProof(cs *compiledStmt, sql string, entry plan.ShareEntry, ok bool) error {
	cs.shares, cs.staleProof = nil, false
	if !ok {
		return nil
	}
	if entry.Fingerprint != plan.Fingerprint(sql) {
		cs.staleProof = true
		return nil
	}
	proven := map[string]bool{}
	for _, name := range entry.Params {
		proven[name] = true
	}
	for _, p := range repeatedParams(cs) {
		name := cs.Params[p].RawName
		if !proven[name] {
			continue
		}
		delete(proven, name)
		if len(cs.shares) == math.MaxUint8 {
			continue
		}
		if cs.shares == nil {
			cs.shares = map[int]uint8{}
		}
		cs.shares[p] = uint8(len(cs.shares) + 1)
	}
	for _, name := range entry.Params {
		if proven[name] {
			return at(fmt.Errorf("sqlgen: share proof: statement %s does not mention :%s more than once as a value; run sqlgen-verify -write-share-proof again", cs.Name, name), "share_proof")
		}
	}
	return nil
}

// shareAction is what the expansion of a statement's arguments does at a mention of a shared parameter, so
// that the argument is appended exactly where the renderer numbers its $N: at the first mention it renders.
type shareAction uint8

const (
	shareAppend   shareAction = iota // the first mention in slot order: append the argument
	shareSkip                        // an earlier mention is rendered whenever this one is: append nothing
	shareFirstRun                    // an earlier mention may not be rendered: append unless one was
)

// shareStep is the shareAction at a mention, and whether the expansion then records that the argument was
// appended (a later mention is a shareFirstRun).
type shareStep struct {
	action shareAction
	record bool
}

// shareActions decides the step at every mention of a shared parameter of cs, walking the slots in the order
// the renderer and the expansion do, and lists the parameters whose expansion records whether their argument
// was appended (those with a shareFirstRun mention). A mention is covered by an earlier one in the same block
// or in a block that encloses it.
func shareActions(cs *compiledStmt) (steps map[*slotRef]shareStep, tracked map[int]bool) {
	if len(cs.shares) == 0 {
		return nil, nil
	}
	type mention struct {
		slot   *slotRef
		param  int
		action shareAction
	}
	var order []mention
	seen := map[int]bool{}
	var walk func(blk *parsedBlock, covered map[int]bool)
	walk = func(blk *parsedBlock, covered map[int]bool) {
		for i := range blk.Slots {
			sl := &blk.Slots[i]
			switch sl.Kind {
			case rt.SlotScalar:
				p := sl.ParamIdx
				if cs.shares[p] == 0 {
					continue
				}
				m := mention{slot: sl, param: p, action: shareAppend}
				switch {
				case covered[p]:
					m.action = shareSkip
				case seen[p]:
					m.action = shareFirstRun
				}
				order = append(order, m)
				seen[p], covered[p] = true, true
			case rt.SlotOptBlock:
				inner := make(map[int]bool, len(covered))
				for p := range covered {
					inner[p] = true
				}
				walk(sl.Inner, inner)
			}
		}
	}
	walk(&cs.Root, map[int]bool{})
	steps, tracked = make(map[*slotRef]shareStep, len(order)), map[int]bool{}
	for k := len(order) - 1; k >= 0; k-- {
		m := order[k]
		steps[m.slot] = shareStep{action: m.action, record: m.action != shareSkip && tracked[m.param]}
		if m.action == shareFirstRun {
			tracked[m.param] = true
		}
	}
	return steps, tracked
}

// sentVar names the generated variable that records whether the argument of a tracked shared parameter was
// appended (shareActions).
func sentVar(p paramDef) string { return "sent" + p.FieldName }
