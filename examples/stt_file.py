"""Speech to text for a file.

    pip install newera-sdk
    export NEWERA_API_KEY=nwc_live_...

    python stt_file.py meeting.wav                  # the language is detected
    python stt_file.py meeting.wav --language ar
    python stt_file.py meeting.wav --words          # each word with its start and end time
    python stt_file.py silence.wav --no-vad        # send the clip to the model even if it has no speech
"""

import argparse
import asyncio

from newera import Newera


async def main(args):
    client = Newera()
    if args.words:
        result = await client.audio.transcribe(args.file, language=args.language, vad=not args.no_vad,
                                               response_format="verbose_json", timestamp_granularities=["word"])
        for w in result.words:
            print("%7.2f %7.2f  %s" % (w.start, w.end, w.word))
    else:
        result = await client.audio.transcribe(args.file, language=args.language, vad=not args.no_vad)
    print(result.text or "(no speech)")
    print("billed audio: %s s" % result.audio_seconds)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("file", help="wav, mp3, m4a, ogg, flac or webm, up to 25 MB and 60 minutes")
    p.add_argument("--language", default=None, help="ar, de, el, en, es, fr, it, ja, ko, nl, pl, pt, vi or zh; omit to detect it")
    p.add_argument("--words", action="store_true", help="print each word with its start and end time (seconds)")
    p.add_argument("--no-vad", action="store_true", help="skip the speech check (vad=False)")
    asyncio.run(main(p.parse_args()))
