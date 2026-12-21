# Where the recording helpers belong

Keep decoding, redaction and output validation in the example package.
Moving `redact.go` into an imported package on its own would introduce
an import cycle. The dependencies run in both directions.

| Source | Declarations used from the other file | References |
| --- | --- | ---: |
| `main.go` | 15 functions and 1 type | 35 |
| `redact.go` | 20 functions, 12 variables and 5 constants | 172 |

For example, the recorder calls `noteRequestName` before redaction.
That function updates the name set and calls `ows` back in the recorder.
Redaction also uses the capture limits, original response and accounting
functions. Passing a few strings to a separate formatting package would
leave those dependencies unresolved. Exporting mutable recording state
would make its lifetime harder to check.

Revisit the split if another caller needs the same behavior. First give
each recording explicit ownership of its inputs and accounting state.
Keep the checks for the assignment wire shape and body limit beside the
code they verify. The wire-shape test reads the declaration in `redact.go`
and must follow it if that type moves.

## Repeating the measurement

The table uses the two implementation files at commit `532fc8c1`. From
this directory, obtain dependency export files with
`go list -deps -export -f '{{if .Export}}{{.ImportPath}} {{.Export}}{{end}}' .`.
Parse both files with `go/parser` using a shared file set and type-check
them together with `go/types` and the export files. For each identifier
in `types.Info.Uses`, retain objects declared in the other file whose
parent is the checked package's scope. Count distinct objects by kind and
count all retained uses separately. This excludes comments, locals,
methods, fields and imports. The counts describe that revision and are
not limits on future changes.

Run `go test -v -run 'TestLedgerSites|TestEveryLedgerSite' .` to check
direct calls to the recording ledger in every non-test Go file here.
The test checks the form argument and ignores comments and quoted text.
A synthetic helper demonstrates that a new file cannot quietly introduce
an unlisted form. The full example suite also checks the output and
wire shape.
