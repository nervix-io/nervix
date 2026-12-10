# LLVM release keys

`release-keys.asc` is the file of public keys LLVM's release managers sign release archives with,
as [releases.llvm.org](https://releases.llvm.org/release-keys.asc) published it on 2026-12-09,
unchanged.

| File | SHA-256 |
| --- | --- |
| `release-keys.asc` | `f38bd19b7f2d22cafa755841e6ce9375b9a2e6d41f7b974e4953d6b084839001` |

`Dockerfile.al2023` takes the compiler, linker, archiver and libclang of its pinned LLVM release
from LLVM's release archive for the build platform. It accepts the archive only when it matches
its pinned checksum and when its detached signature verifies against these keys with the pinned
signer's fingerprint (`LLVM_SIGNING_KEY`). LLVM 23.1.7's archives are signed by Douglas Yung's key,
`FFB3368980F3E6BB5737145A316C56D064CACBA5`.

When updating the pinned release, update `LLVM_RELEASE`, both archive checksums and, if another
release manager signed the archives, `LLVM_SIGNING_KEY`. If that signer's key is not in this file,
replace the file with the one releases.llvm.org publishes, and update its checksum and date here.
