#!/bin/sh
set -eu

# Verify the executable pair, distribution build flags and every required capability.
version=7.1.6-0+deb13u1
for tool in /usr/bin/ffmpeg /usr/bin/ffprobe; do
    "$tool" -version | sed -n '1p' | grep -F "version $version "
    "$tool" -buildconf 2>&1 | grep -xE ' +--enable-gpl'
    "$tool" -protocols | grep -xE ' +fd'
done

require() {
    options="$(/usr/bin/ffmpeg -hide_banner "$1")"
    shift
    for entry in "$@"; do
        printf '%s\n' "$options" | grep -Eq "^ *[^ ]+ +($entry)( |,)"
    done
}
require -encoders libx264 libmp3lame aac pcm_s16le
require -decoders h264 aac mp3 pcm_s16le
require -muxers mp4 mp3 matroska wav 'null'
require -demuxers mov matroska mp3 wav

dest=/opt/uvibe/fixtures
mkdir -p "$dest"
make_media() {
    /usr/bin/ffmpeg -hide_banner -loglevel error -nostdin -n -cpucount 1 \
        -filter_threads 1 -filter_complex_threads 1 "$@"
}
make_media -f lavfi -i 'sine=frequency=660:sample_rate=16000:duration=1' \
    -c:a pcm_s16le -fflags +bitexact -flags:a +bitexact "$dest/tone-wav.wav"
make_media -f lavfi -i 'testsrc2=size=160x96:rate=24:duration=2' \
    -f lavfi -i 'sine=frequency=440:sample_rate=48000:duration=2' \
    -map 0:v:0 -map 1:a:0 -c:v libx264 -threads:v 1 -preset veryfast -crf 24 \
    -pix_fmt yuv420p -c:a aac -threads:a 1 -b:a 48k -fflags +bitexact \
    "$dest/av-mp4.mp4"
make_media -i "$dest/av-mp4.mp4" -map 0 -c copy -fflags +bitexact "$dest/av-mkv.mkv"
make_media -i "$dest/av-mp4.mp4" -map 0:v:0 -c copy -fflags +bitexact "$dest/video-mp4.mp4"
chmod 0555 "$dest"
for fixture in "$dest"/*; do
    size="$(stat -c %s "$fixture")"
    test "$size" -gt 0 && test "$size" -le 65536
    chmod 0444 "$fixture"
done
