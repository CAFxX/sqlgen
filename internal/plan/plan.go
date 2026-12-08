// Package plan is the verification plan of a sqlgen configuration: every statement with its declared output
// columns, and the SQL variants its generated code can send, each with the Go type bound to every
// placeholder. Package sqlgen builds it (it alone knows how a statement renders) and the sqlgen-verify
// command (module github.com/CAFxX/sqlgen/cmd/sqlgen-verify) checks it against a database. It is internal: neither
// side exports it to users.
package plan

// Plan is the verification plan of one configuration file.
type Plan struct {
	Dialect    string // the dialect: key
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
}

// Arg is a value bound to a placeholder.
type Arg struct {
	Name   string // the parameter (":name"), the tuple field ("rows.Field") or the cursor column ("seek column")
	GoType string
}

// FromYAML builds the plan of a configuration file, whose name errors carry. Package sqlgen sets it when it
// is initialised; a configuration that does not generate is an error.
var FromYAML func(file string, data []byte) (*Plan, error)
