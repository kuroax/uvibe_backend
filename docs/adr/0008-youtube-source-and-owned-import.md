# 0008 YouTube source identity and owned-content import

**Status** Accepted for offline source identification and the direction of the first owned-content verification. Automated acquisition and acquired-media execution require separate authorization and evidence.

YouTube is Uvibe’s only media provider. The product flow is source identification, authorized acquisition, private quarantine, isolated processing, and verified MP3 or MP4 delivery. This decision supersedes the Vimeo provider selection and acquisition candidate. [Historical provider validation](../security/2026-11-first-provider-validation.md), [historical API integration](../security/2026-12-vimeo-api-integration.md).

## Source contract

`uvibe.features.media_sources.youtube.validate_youtube_source` returns a `YouTubeVideo` identified by one case-sensitive, 11-character ASCII ID matching `[A-Za-z0-9_-]{11}`. It performs no network I/O. These are the accepted forms.

| Exact hostname | Exact path | Query |
| --- | --- | --- |
| `youtube.com`, `www.youtube.com` | `/watch` | Exactly `v=VIDEO_ID` |
| `youtu.be` | `/VIDEO_ID` | Absent |
| `youtube.com`, `www.youtube.com` | `/shorts/VIDEO_ID` | Absent |

HTTPS and the hostname are case-insensitive. An explicit port must be spelled `443`. Path and query are literal and case-sensitive. Credentials, fragments, whitespace, encoded forms, empty query delimiters, extra or repeated parameters, trailing slashes, and all other hosts and paths are rejected. The canonical URL is `https://www.youtube.com/watch?v=VIDEO_ID`. Playlists, channels, and live streams are outside the product contract. A syntactically valid watch ID can identify a live stream, so a future authorized acquisition path must verify video type before admission. Identity alone establishes neither existence, access, rights, nor execution eligibility.

## Acquisition decision

Start with a manually exported, owner-controlled video from YouTube Studio for a separately approved, private import verification. Establish provider permission for the chosen mechanism and the rights to store, convert, and deliver that specific content. Google Takeout also exports uploaded videos. The Data Portability API is a separate OAuth-based archive mechanism with eligibility and app review requirements. YouTube Data API video metadata supplies no downloadable audiovisual payload. [YouTube owner export](https://support.google.com/youtube/answer/56100), [Data Portability API](https://developers.google.com/data-portability), [YouTube Data API](https://developers.google.com/youtube/v3/docs/videos/list).

Keep the existing acquisition coordinator, sealed quarantine, and isolated Fetch checks for synthetic verification. Keep yt-dlp in its dedicated synthetic evaluation image under [ADR 0007](0007-yt-dlp-extraction-evaluation.md). Direct automated acquisition via yt-dlp is rejected for adoption at present. The supported complete transport integration, enforceable request scope for native networking, and provider authorization have yet to be established. The first owned-content slice uses a bounded private Linux file handoff and a local export receipt in the existing ledger. It needs no network adapter or downloader. [Compatibility, handoff and resource requirements](../security/youtube-acquisition.md).
