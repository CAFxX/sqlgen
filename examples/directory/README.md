# Member directory

The member list of a multi-tenant application, from one SQL statement. It teaches:

- **Optional filters** (`{?Name: ...}`): each block of the statement becomes a typed option.
- **Caller-chosen order** (`sqlgen.Order`): any of the listed columns, ascending or descending.
- **Keyset pagination** (`sqlgen.Seek`): the next page starts after the last row of this one, so
  rows added ahead of it do not shift it. A cursor used with another order is an error.
- **Column masks**: read only the columns you need, besides the sort columns, which are always
  read; the others are left zero. No mask reads every column.
- **Refusing instead of guessing**: an empty list of statuses is an error, not "any status".

## Read it in this order

1. [schema.sql](schema.sql): one table.
2. [sqlgen.yaml](sqlgen.yaml): the statement, commented.
3. [directory.go](directory.go): the service turns a `Search` into one call.
4. [example_test.go](example_test.go): the story, with the output it must print.

`directory_gen.go` is generated from `sqlgen.yaml`; read it only for signatures.

## Run it

From the root of the repository:

```sh
go test -v ./examples/directory    # the story, on an in-memory SQLite database
go generate ./examples/directory   # regenerate directory_gen.go after editing sqlgen.yaml
```

Every filter, order and cursor is described in [DOCS.md](../../DOCS.md), sections 2.5 and 2.6.
