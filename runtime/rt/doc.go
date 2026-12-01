// Package rt is the runtime plumbing that sqlgen-generated code and the wire drivers (pgxwire,
// mysqlwire, runtime/wire) share: statement cache, query descriptors, the pipeline engine and the wire
// contract data.
//
// This package is for generated code and for wire drivers; there is no API promise: it may change in any
// release, and generated code must be regenerated with the matching sqlgen (see GeneratedCodeV2).
// Applications import package runtime instead, which declares everything an application may use;
// some of its types are aliases of types declared here, which is why their fields are documented here.
package rt
