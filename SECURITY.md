# Security

[Report a vulnerability privately on GitHub](https://github.com/zipline-ci/fast-artifact/security/advisories/new).
Include the action version or commit, runner OS and steps to reproduce the problem.
Remove tokens and private files from any example or log. Please use the private
report to coordinate disclosure with us before posting details publicly.

fast-artifact handles a job's short-lived artifact credentials and writes files from zips it
downloads. Reports about either are especially welcome: a credential that reaches a log or a
third party, or an archive entry that is written outside the directory it is extracted to.
