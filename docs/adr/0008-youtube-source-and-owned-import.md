# 0008 YouTube source identity and owned-content import

**Status** Accepted for offline source identification and the direction of the first owned-content verification. Automated acquisition and acquired-media execution require separate authorization and evidence.

YouTube is Uvibe’s only media provider. The intended product flow is source identification, authorized acquisition, private quarantine, isolated processing, and verified MP3 or MP4 delivery. This decision supersedes the Vimeo provider selection and its retired acquisition candidate. The former provider work demonstrated a credential-free simulation followed by a dummy-credential integration. The proposed live pilot was unexecuted.

## Source contract

`uvibe.features.media_sources.youtube.validate_youtube_source` returns a `YouTubeVideo` identified by one case-sensitive, 11-character ASCII ID matching `[A-Za-z0-9_-]{11}`. It performs no network I/O. These are the accepted forms.

| Exact hostname | Exact path | Query |
| --- | --- | --- |
| `youtube.com`, `www.youtube.com` | `/watch` | Exactly one `v=VIDEO_ID`, with optional `list` and `index` playback parameters |
| `youtu.be` | `/VIDEO_ID` | Absent |
| `youtube.com`, `www.youtube.com` | `/shorts/VIDEO_ID` | Absent |

HTTPS and the hostname are case-insensitive. An explicit port must be spelled `443`. Path and query are literal and case-sensitive. `list` accepts nonempty ASCII letters, digits, underscores, and hyphens. `index` accepts nonempty ASCII digits. The canonical URL is `https://www.youtube.com/watch?v=VIDEO_ID` and omits both playback parameters. Credentials, fragments, whitespace, encoded forms, empty query delimiters, unknown or repeated parameters, trailing slashes, and all other hosts and paths are rejected. Playlists, channels, and live streams are outside the product contract. A syntactically valid watch ID can identify a live stream, so a future authorized acquisition path must verify video type before admission. Identity alone establishes neither existence, access, rights, nor execution eligibility.

## Acquisition decision

Use a manually exported, owner-controlled Studio video for the first separately approved real verification. The Linux operator import is implemented and has synthetic regression coverage. A real Studio export remains unverified. Establish provider permission for the chosen mechanism and the rights to store, convert and deliver that specific content. [Operator procedure, provider options and rights](../security/youtube-acquisition.md).

Keep the existing acquisition coordinator, sealed quarantine, and isolated Fetch checks for synthetic verification. Keep yt-dlp in its dedicated synthetic evaluation image under [ADR 0007](0007-yt-dlp-extraction-evaluation.md). Direct automated acquisition via yt-dlp is rejected for adoption at present. The supported complete transport integration, enforceable request scope for native networking, and provider authorization have yet to be established. The first owned-content slice uses a bounded private Linux file handoff and a local export receipt in the existing ledger. It needs no network adapter or downloader. [Compatibility, handoff and resource requirements](../security/youtube-acquisition.md).
