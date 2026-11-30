# ADR 0003 · Native multimedia tools in the trusted worker

Native package and profile decisions accepted for local development. [ADR 0004](0004-isolated-media-execution.md) supersedes the runtime placement and descriptor transfer decisions.

## Context

Uvibe needs typed inspection, four fixed conversion profiles and independently verified output through the durable conversion pipeline. The Worker already owns process supervision, artifact staging and the publication fence. The API and Maintenance processes have no native multimedia execution responsibility.

## Decision

Install Debian Trixie FFmpeg and FFprobe from the same signed archive snapshot in the worker image. Pin package `7:7.1.5-0+deb13u1` and hold the native dependency closure to the snapshot. Use the Debian package for its maintained stable release branch, coordinated native library updates and ARM64 and amd64 availability. Require `libx264`, `libmp3lame` and native AAC plus the formats, decoders and seekable `fd` protocol used by the profiles. Check the packaged executables during the image build and generate the synthetic fixtures in that same stage. Install Python production dependencies in both runtime targets and keep the test image separate.

The conversion feature plans and verifies media against typed contracts. The multimedia adapter translates plans into fixed native arguments and reads bounded structured inspection output. Pass descriptors for an immutable fixture and a private, exclusively created output. Run the native tools under the existing process supervisor with a child-local syscall filter for socket creation. Keep the worker's PostgreSQL connectivity and existing artifact publication identity. Reuse the current attempt reservation and keep the 64 KiB artifact limit.

## Consequences

Both tools and their dependency surface add weight to the worker image. Refresh the snapshot, version and capability checks together after reviewing Debian security updates. This build enables GPL components through `libx264`. Before redistribution, retain the license and copyright notices and satisfy the corresponding source and build-material obligations for the exact shipped FFmpeg build and libraries. Debian publishes the source tarball, packaging patches and package copyright data. Review codec rights for the intended activity and jurisdictions before redistribution or public use. The verified operating scope is local synthetic media. Parser and executable filesystem isolation, quota enforcement, production storage and remaining security findings are deployment work.

[Debian Trixie package and source](https://packages.debian.org/trixie/ffmpeg), [Debian snapshot archive](https://snapshot.debian.org/), [Debian FFmpeg tracker](https://security-tracker.debian.org/tracker/source-package/ffmpeg), [FFmpeg license and legal information](https://ffmpeg.org/legal.html).
