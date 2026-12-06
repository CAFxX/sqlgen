// Package plan is the verification plan of a sqlgen configuration: every statement with its declared output
// columns, and the SQL variants its generated code can send, each with the Go type bound to every
// placeholder. Package sqlgen builds it (it alone knows how a statement renders) and the sqlgen-verify
// command (module github.com/CAFxX/sqlgen/verify) checks it against a database. It is internal: neither
// side exports it to users.
package plan

// Plan is the verification plan of one configuration file.
type Plan struct {
	Dialect string // the dialect: key
	// ShareProof is the share proof file the configuration names (share_proof:, resolved against the
	// configuration's directory; see share.go), "" when it names none. Unproven lists the statements of the
	// file that no statement of the configuration has.
	ShareProof string
	Unproven   []string
	Statements []Statement
}

// Statement is one statement of the configuration.
type Statement struct {
	Name string
	Kind string // exec, one, many or subquery
	// Verb is the statement's top-level verb: select, insert, update, delete, or "" for anything else
	// (a CALL, a DDL statement, ...).
	Verb string
	// Returning: an INSERT / UPDATE / DELETE with a RETURNING clause.
	Returning bool
	Line      int // line of the statement's name: key in the configuration file; 0 when unknown
	Columns   []Column
	// Order holds the Columns index of each sqlgen.Order(...) column, in their declared order (the last
	// one is the tie-breaker); nil without a sqlgen.Order directive.
	Order []int
	// Seek: the statement has a sqlgen.Seek directive.
	Seek     bool
	Variants []Variant
	// Calls are the functions a statement that is split into chunks calls in its select list: none of them
	// may be an aggregate in the database.
	Calls []Call
	// Fingerprint identifies the statement's SQL in a share proof (Fingerprint).
	Fingerprint string
	// Repeated are the parameters (":name") that the statement mentions more than once as a value, in the
	// order of their first mention: those whose mentions can share one $N once proven (empty on the ?
	// dialects). Shared are those the generated code sends once (the share proof proved them); StaleProof:
	// the share proof has an entry for the statement made from other SQL, so it shares none.
	Repeated   []string
	Shared     []string
	StaleProof bool
}

// Call is a called function.
type Call struct {
	Schema string // "" when unqualified; unquoted, as the catalog holds it
	Name   string // unquoted, as the catalog holds it
	// Written is the name as the SQL writes it (unquoted words in lower case).
	Written string
	// Declared: the statement lists it in scalar_functions:.
	Declared bool
	// Attribute: the SQL writes x.name, which PostgreSQL calls name(x) when x has no column name.
	Attribute bool
}

// Column is a declared output column.
type Column struct {
	Name   string // the output column name (alias)
	Expr   string // the SQL expression without its alias, as written; "" for a column of an optional block
	GoType string
	Block  string // the {?Name: ...} block that holds it, "" for an unconditional column
}

// Variant is one combination of the statement's dynamic dimensions (optional blocks, projection, sort,
// cursor) rendered with every collection at the representative size.
type Variant struct {
	// Label names the combination ("base" for every block off, all columns, the default sort, no cursor).
	Label string
	// Line is the configuration line most specific to the variant: the first enabled block's, else the
	// statement's first SQL line.
	Line int
	// Columns holds the Statement.Columns indexes the variant returns, in order.
	Columns []int
	// Hidden is the number of result columns the variant returns after Columns: the computed column of a
	// condition (the "cond" variants), which no generated row carries.
	Hidden int
	// Renders holds the SQL of the variant: one per candidate query composed into its sqlgen.Query slots
	// (exactly one when it has none). Empty when a slot has no candidate in the configuration.
	Renders []Render
}

// Render is the SQL text of a variant and the value bound to each of its placeholders, in order.
type Render struct {
	SQL      string
	Args     []Arg
	Composed []string // the statements whose queries fill the sqlgen.Query slots, in slot order
	// Mentions locates, when a repeated parameter (Statement.Repeated, of the statement or of a composed
	// one) is mentioned twice or more in the render, every mention in Unshared: the render with one
	// placeholder per mention (SQL itself when it shares nothing).
	Unshared string
	Mentions []Mentions
}

// Mentions are the mentions of a repeated parameter in a render.
type Mentions struct {
	Statement string // the statement whose parameter it is: the render's own or a composed one
	Param     string // ":name"
	At        []int  // the 1-based placeholder numbers of its mentions in Render.Unshared
}

// Arg is a value bound to a placeholder.
type Arg struct {
	Name   string // the parameter (":name"), the tuple field ("rows.Field") or the cursor column ("seek column")
	GoType string
	// Of names the statement of a repeated parameter (Statement.Repeated) the value is bound for; "" for any
	// other value.
	Of string
}

// FromYAML builds the plan of a configuration file, whose name errors carry. Package sqlgen sets it when it
// is initialised; a configuration that does not generate is an error.
var FromYAML func(file string, data []byte) (*Plan, error)
