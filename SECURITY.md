# Security

Please report security problems privately, not in a public issue: write to contact@ndcompany.in with "NosyJackdaw security" in the subject. Say which version and system you use, what happens, and how to reproduce it.

Examples: a crawled page that can make NosyJackdaw run code or write outside its output folder.

Fixes go into the next release, so please check that the problem is still there in the [latest version](https://github.com/NDcompany/NosyJackdaw/releases/latest) first.

Every release file is built by GitHub Actions from the tagged source, starting with v0.1.1. To check that a file you downloaded came from there:

```shell
gh attestation verify <file> --repo NDcompany/NosyJackdaw
```
