# Compatibility catalog validator

`cargo run -p compat-check -- --dir compat/3.5.0` checks JSONL syntax, uniqueness,
config occurrence ordering, stable SHA256 source IDs, manifest source references,
Git blob shape, and scenario source/blob consistency and method-line references.
Scenario Java sources are self-contained references, not entries in manifest.sources.
No server or JVM is contacted. Git blob existence and upstream line contents cannot
be verified without the pinned upstream checkout.

Without `--evidence FILE`, all 2407 indexed records remain unassessed and zero pass.
An optional evidence JSONL contains `id`, `status` (unassessed, failed, unsupported,
passed); passed records also require `test`, `build`, and `implementation` pointing to
nonempty local files relative to the evidence JSONL. Unknown/duplicate IDs, invalid
statuses and absent evidence files fail validation. Recorded results are supplied
claims backed by local files; the validator does not execute or certify their tests.
Catalog counts are source inventory, never feature completeness percentages.

Use `--require-complete` for the strict evidence check. It pins the SHA-256
of all four Hadoop 3.5.0 catalog inputs and requires 2407 passing records.
A missing, failed, unsupported or unassessed entry fails the check. This checks
inventory integrity and presence of evidence files. Reviewers still have to
check that each evidence file actually proves the corresponding claim.

`--native-binary PATH` runs an installed objdump/llvm-readobj/dumpbin or Unix
readelf/otool to inspect direct shared-library imports and rejects JVM/JLI imports.
It fails when no inspector works; absence of direct JVM imports does not prove that
runtime plugins or child processes cannot load a JVM. This check itself needs no JVM.

CI reports: `--report PATH` writes the same JSON printed on stdout, including failed
native/Docker checks; validation failure returns a nonzero exit status. Repeat
`--native-binary` to inspect multiple executables. `--docker-image LOCAL_IMAGE`
resolves an already present image to its immutable ID, then runs an isolated,
nonroot, read-only, networkless shell probe for Java commands and JVM library
candidates. It never pulls the image. The probe requires a POSIX shell and find;
its scan is limited to /usr, /opt and /lib. Arbitrary plugins remain outside scope.

The GitHub Actions workflow runs fmt, workspace clippy/tests/build, source inventory
validation, native import checks and a Docker runtime smoke test, and uploads JSON
reports even when a later check fails. The Ubuntu runner and runtime image use the
same release to keep the binary's glibc version compatible.
